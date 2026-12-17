use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::{BuildHasher, Hash, Hasher, RandomState};

use serde_json::Value;

use crate::{
    Env, EvaluationBudget, EvaluationLimits, ExprError, ExpressionResolver, JsonValue, Numeric,
    OperatorCatalog, OperatorId, PathSegments,
};
use flektor_contracts::domain::utils::MAX_ARRAY_ITEMS;

struct CanonicalHash<'a>(&'a Value);

enum CanonicalBucket {
    Single(usize),
    Collisions(Vec<usize>),
}

struct CanonicalBuckets(HashMap<u64, CanonicalBucket>);

#[derive(Clone, Copy)]
enum NumericReduction {
    Sum,
    Average,
    Minimum,
    Maximum,
}

pub(crate) struct NumericReducer {
    reduction: NumericReduction,
    total: Numeric,
    extreme: Option<Numeric>,
    count: usize,
}

#[derive(Clone, Copy)]
struct SortKey<'path> {
    path: &'path str,
    descending: bool,
    nulls_first: bool,
}

impl CanonicalBuckets {
    fn with_capacity(capacity: usize) -> Self {
        Self(HashMap::with_capacity(capacity))
    }

    fn insert(&mut self, hash: u64, canonical: Value, kept: &mut Vec<Value>) -> bool {
        let index = kept.len();
        let inserted = match self.0.entry(hash) {
            Entry::Vacant(entry) => {
                entry.insert(CanonicalBucket::Single(index));
                true
            }
            Entry::Occupied(mut entry) => match entry.get_mut() {
                CanonicalBucket::Single(previous) => {
                    if kept[*previous] == canonical {
                        false
                    } else {
                        let previous = *previous;
                        *entry.get_mut() = CanonicalBucket::Collisions(vec![previous, index]);
                        true
                    }
                }
                CanonicalBucket::Collisions(indices) => {
                    if indices.iter().any(|&previous| kept[previous] == canonical) {
                        false
                    } else {
                        indices.push(index);
                        true
                    }
                }
            },
        };
        if inserted {
            kept.push(canonical);
        }
        inserted
    }
}

impl NumericReducer {
    pub(crate) fn new(operator: &str) -> Result<Self, ExprError> {
        let reduction = match operator {
            "$sum" | "$sumBy" => NumericReduction::Sum,
            "$avg" | "$avgBy" => NumericReduction::Average,
            "$min" | "$minBy" => NumericReduction::Minimum,
            "$max" | "$maxBy" => NumericReduction::Maximum,
            _ => {
                return Err(ExprError::UnknownOperator {
                    operator: operator.to_string(),
                });
            }
        };
        Ok(Self {
            reduction,
            total: Numeric::Integer(0),
            extreme: None,
            count: 0,
        })
    }

    pub(super) fn add(&mut self, value: &Value) -> Result<(), ExprError> {
        let numeric = Numeric::parse(self.count, value)?;
        match self.reduction {
            NumericReduction::Sum | NumericReduction::Average => {
                self.total = self.total.clone().checked_add(numeric)?;
            }
            NumericReduction::Minimum => {
                if self
                    .extreme
                    .as_ref()
                    .is_none_or(|extreme| numeric.compare(extreme).is_lt())
                {
                    self.extreme = Some(numeric);
                }
            }
            NumericReduction::Maximum => {
                if self
                    .extreme
                    .as_ref()
                    .is_none_or(|extreme| numeric.compare(extreme).is_gt())
                {
                    self.extreme = Some(numeric);
                }
            }
        }
        self.count += 1;
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Value, ExprError> {
        match self.reduction {
            NumericReduction::Sum => Ok(self.total.value()),
            NumericReduction::Average if self.count == 0 => Ok(Value::Null),
            NumericReduction::Average => self.total.divided_by(self.count),
            NumericReduction::Minimum | NumericReduction::Maximum => {
                Ok(self.extreme.map_or(Value::Null, Numeric::value))
            }
        }
    }
}

impl Hash for CanonicalHash<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self.0 {
            Value::Null => 0_u8.hash(state),
            Value::Bool(value) => {
                1_u8.hash(state);
                value.hash(state);
            }
            Value::Number(number) => {
                2_u8.hash(state);
                if let Some(value) = number.as_f64() {
                    0_u8.hash(state);
                    let normalized = if value == 0.0 { 0.0 } else { value };
                    normalized.to_bits().hash(state);
                } else {
                    1_u8.hash(state);
                    number.to_string().hash(state);
                }
            }
            Value::String(value) => {
                3_u8.hash(state);
                value.len().hash(state);
                state.write(value.as_bytes());
            }
            Value::Array(values) => {
                4_u8.hash(state);
                values.len().hash(state);
                for value in values {
                    Self(value).hash(state);
                }
            }
            Value::Object(values) => {
                5_u8.hash(state);
                values.len().hash(state);
                for (key, value) in values {
                    key.len().hash(state);
                    state.write(key.as_bytes());
                    Self(value).hash(state);
                }
            }
        }
    }
}

/// Evaluates collection filters and numeric aggregate operators.
pub struct AggregateEvaluator;

impl AggregateEvaluator {
    pub(super) fn reduce_resolved(
        operator: &str,
        selected: &[Value],
        count: u64,
    ) -> Result<Value, ExprError> {
        match operator {
            "$count" | "$length" => Ok(count.into()),
            _ => {
                let mut reducer = NumericReducer::new(operator)?;
                for value in selected {
                    reducer.add(value)?;
                }
                reducer.finish()
            }
        }
    }

    pub(super) fn evaluate_collection_resolved(
        id: OperatorId,
        raw: &Value,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        let operator = id.name();
        let object = raw.as_object().ok_or(ExprError::OperatorField {
            operator,
            field: "<object>".to_string(),
            issue: "must be an object",
        })?;
        let source =
            object
                .get("from")
                .and_then(Value::as_array)
                .ok_or(ExprError::OperatorField {
                    operator,
                    field: "from".to_string(),
                    issue: "must resolve to an array",
                })?;
        if source.len() > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: operator.to_string(),
                items: source.len(),
                limit: MAX_ARRAY_ITEMS,
            });
        }
        match id {
            OperatorId::Slice => {
                let start = object
                    .get("start")
                    .or_else(|| object.get("offset"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0) as usize;
                let count = object
                    .get("count")
                    .and_then(Value::as_u64)
                    .unwrap_or(source.len() as u64) as usize;
                let slice = source.iter().skip(start).take(count);
                budget.ensure_output_array(slice)?;
                let output_items = source.iter().skip(start).take(count).collect::<Vec<_>>();
                budget.charge_steps(output_items.len())?;
                Ok(Value::Array(output_items.into_iter().cloned().collect()))
            }
            OperatorId::Distinct => {
                budget.charge_steps(source.len())?;
                let hasher = RandomState::new();
                let mut kept_canonical = Vec::with_capacity(source.len());
                let mut buckets = CanonicalBuckets::with_capacity(source.len());
                let mut output = Vec::with_capacity(source.len());
                let mut output_bytes = 2usize;
                for item in source {
                    budget.ensure_output_size(item)?;
                    let canonical = JsonValue::canonicalize_json(item);
                    let hash = hasher.hash_one(CanonicalHash(&canonical));
                    if buckets.insert(hash, canonical, &mut kept_canonical) {
                        budget.ensure_output_array_append(
                            &mut output_bytes,
                            output.is_empty(),
                            item,
                        )?;
                        output.push(item);
                    }
                }
                Ok(Value::Array(output.into_iter().cloned().collect()))
            }
            OperatorId::Sort | OperatorId::SortBy => {
                let sort_cost = if source.len() > 1 {
                    source
                        .len()
                        .saturating_mul((usize::BITS - (source.len() - 1).leading_zeros()) as usize)
                } else {
                    source.len()
                };
                budget.charge_steps(sort_cost)?;
                budget.ensure_output_array(source.iter())?;
                let global_descending = match object.get("order") {
                    _ if id == OperatorId::SortBy => false,
                    Some(Value::String(order)) if order.eq_ignore_ascii_case("asc") => false,
                    Some(Value::String(order)) if order.eq_ignore_ascii_case("desc") => true,
                    Some(_) => {
                        return Err(ExprError::OperatorField {
                            operator,
                            field: "order".to_string(),
                            issue: "must be ASC or DESC",
                        });
                    }
                    None => false,
                };
                let keys =
                    AggregateEvaluator::sort_keys(object.get("by"), global_descending, operator)?;
                let mut output = source.iter().collect::<Vec<_>>();
                if keys.is_empty() {
                    output.sort_by(|left, right| {
                        let ordering = AggregateEvaluator::compare_json(left, right);
                        if global_descending {
                            ordering.reverse()
                        } else {
                            ordering
                        }
                    });
                } else {
                    output.sort_by(|left, right| {
                        AggregateEvaluator::compare_sort_keys(left, right, &keys)
                    });
                }
                Ok(Value::Array(output.into_iter().cloned().collect()))
            }
            _ => Err(ExprError::UnknownOperator {
                operator: operator.to_string(),
            }),
        }
    }

    fn sort_keys<'path>(
        by: Option<&'path Value>,
        global_descending: bool,
        operator: &'static str,
    ) -> Result<Vec<SortKey<'path>>, ExprError> {
        let Some(by) = by else {
            return Ok(Vec::new());
        };
        if let Some(path) = by.as_str() {
            PathSegments::validate_segments(path).map_err(|_| ExprError::OperatorField {
                operator,
                field: "by".to_string(),
                issue: "contains an invalid path",
            })?;
            return Ok(vec![SortKey {
                path,
                descending: global_descending,
                nulls_first: true,
            }]);
        }
        let entries = by.as_array().ok_or(ExprError::OperatorField {
            operator,
            field: "by".to_string(),
            issue: "must be a path or an array of path entries",
        })?;
        let mut keys = Vec::with_capacity(entries.len());
        for entry in entries {
            let fields = entry.as_object().ok_or(ExprError::OperatorField {
                operator,
                field: "by".to_string(),
                issue: "entries must be objects",
            })?;
            for field in fields.keys() {
                if !["path", "order", "nulls"].contains(&field.as_str()) {
                    return Err(ExprError::OperatorField {
                        operator,
                        field: field.clone(),
                        issue: "is not declared in a sort path entry",
                    });
                }
            }
            let path =
                fields
                    .get("path")
                    .and_then(Value::as_str)
                    .ok_or(ExprError::OperatorField {
                        operator,
                        field: "by.path".to_string(),
                        issue: "must be a string",
                    })?;
            PathSegments::validate_segments(path).map_err(|_| ExprError::OperatorField {
                operator,
                field: "by.path".to_string(),
                issue: "contains an invalid path",
            })?;
            let descending = match fields.get("order") {
                Some(Value::String(order)) if order.eq_ignore_ascii_case("asc") => false,
                Some(Value::String(order)) if order.eq_ignore_ascii_case("desc") => true,
                Some(_) => {
                    return Err(ExprError::OperatorField {
                        operator,
                        field: "by.order".to_string(),
                        issue: "must be ASC or DESC",
                    });
                }
                None => global_descending,
            };
            let nulls_first = match fields.get("nulls") {
                Some(Value::String(nulls)) if nulls.eq_ignore_ascii_case("first") => true,
                Some(Value::String(nulls)) if nulls.eq_ignore_ascii_case("last") => false,
                Some(_) => {
                    return Err(ExprError::OperatorField {
                        operator,
                        field: "by.nulls".to_string(),
                        issue: "must be FIRST or LAST",
                    });
                }
                None => true,
            };
            keys.push(SortKey {
                path,
                descending,
                nulls_first,
            });
        }
        Ok(keys)
    }

    fn compare_sort_keys(left: &Value, right: &Value, keys: &[SortKey<'_>]) -> Ordering {
        for key in keys {
            let left_value = PathSegments::lookup_path(left, key.path)
                .ok()
                .filter(|value| !value.is_null());
            let right_value = PathSegments::lookup_path(right, key.path)
                .ok()
                .filter(|value| !value.is_null());
            let ordering = match (left_value, right_value) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => {
                    if key.nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (Some(_), None) => {
                    if key.nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (Some(left), Some(right)) => {
                    let ordering = AggregateEvaluator::compare_json(left, right);
                    if key.descending {
                        ordering.reverse()
                    } else {
                        ordering
                    }
                }
            };
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        Ordering::Equal
    }

    pub(crate) fn compare_json(left: &Value, right: &Value) -> Ordering {
        let rank = |value: &Value| match value {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Number(_) => 2,
            Value::String(_) => 3,
            Value::Array(_) => 4,
            Value::Object(_) => 5,
        };
        match rank(left).cmp(&rank(right)) {
            Ordering::Equal => match (left, right) {
                (Value::Null, Value::Null) => Ordering::Equal,
                (Value::Bool(left), Value::Bool(right)) => left.cmp(right),
                (Value::Number(left), Value::Number(right)) => {
                    Numeric::compare_json_numbers(left, right)
                }
                (Value::String(left), Value::String(right)) => left.cmp(right),
                (Value::Array(left), Value::Array(right)) => {
                    for (left, right) in left.iter().zip(right) {
                        let ordering = AggregateEvaluator::compare_json(left, right);
                        if ordering != Ordering::Equal {
                            return ordering;
                        }
                    }
                    left.len().cmp(&right.len())
                }
                (Value::Object(left), Value::Object(right)) => {
                    for ((left_key, left_value), (right_key, right_value)) in left.iter().zip(right)
                    {
                        match left_key.cmp(right_key) {
                            Ordering::Equal => {
                                let ordering =
                                    AggregateEvaluator::compare_json(left_value, right_value);
                                if ordering != Ordering::Equal {
                                    return ordering;
                                }
                            }
                            ordering => return ordering,
                        }
                    }
                    left.len().cmp(&right.len())
                }
                _ => Ordering::Equal,
            },
            ordering => ordering,
        }
    }

    /// Evaluates a numeric or count aggregate using the default evaluation budget.
    pub fn evaluate_aggregate(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
    ) -> Result<Value, ExprError> {
        let mut budget = EvaluationBudget::new(EvaluationLimits::default())?;
        AggregateEvaluator::evaluate_aggregate_with_budget(
            operator,
            raw,
            environment,
            depth,
            &mut budget,
        )
    }

    pub(super) fn evaluate_aggregate_with_budget(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        let (from, where_clause, select) = AggregateEvaluator::shape(operator, raw)?;
        let source =
            ExpressionResolver::resolve_inner_with_budget(from, environment, depth + 1, budget)?;
        let items = source.as_array().ok_or_else(|| ExprError::NotACollection {
            operator: operator.to_string(),
        })?;
        if items.len() > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: operator.to_string(),
                items: items.len(),
                limit: MAX_ARRAY_ITEMS,
            });
        }
        let count_only = matches!(operator, "$count" | "$length");
        let mut reducer = if count_only {
            None
        } else {
            Some(NumericReducer::new(operator)?)
        };
        let mut count = 0_u64;
        for item in items {
            budget.charge_steps(1)?;
            let scoped = environment.with_item(item);
            let matches = where_clause
                .map(|condition| {
                    ExpressionResolver::resolve_inner_with_budget(
                        condition,
                        &scoped,
                        depth + 1,
                        budget,
                    )
                    .and_then(|value| {
                        ExpressionResolver::strict_truthy(environment, "truthiness", &value)
                    })
                })
                .transpose()?
                .unwrap_or(true);
            if matches {
                if count_only {
                    if let Some(expression) = select {
                        ExpressionResolver::resolve_inner_with_budget(
                            expression,
                            &scoped,
                            depth + 1,
                            budget,
                        )?;
                    }
                    count += 1;
                } else {
                    let selected = match select {
                        Some(expression) => ExpressionResolver::resolve_inner_with_budget(
                            expression,
                            &scoped,
                            depth + 1,
                            budget,
                        )?,
                        None => Cow::Borrowed(item),
                    };
                    reducer
                        .as_mut()
                        .ok_or_else(|| ExprError::UnknownOperator {
                            operator: operator.to_string(),
                        })?
                        .add(selected.as_ref())?;
                }
            }
        }
        match reducer {
            Some(reducer) => reducer.finish(),
            None => Ok(count.into()),
        }
    }

    /// Evaluates a collection-producing operator using the default budget.
    pub fn evaluate_collection(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
    ) -> Result<Value, ExprError> {
        let mut budget = EvaluationBudget::new(EvaluationLimits::default())?;
        AggregateEvaluator::evaluate_collection_with_budget(
            operator,
            raw,
            environment,
            depth,
            &mut budget,
        )
    }

    pub(super) fn evaluate_collection_with_budget(
        operator: &str,
        raw: &Value,
        environment: &Env<'_>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Value, ExprError> {
        let id = OperatorCatalog::lookup(operator)
            .map(|descriptor| descriptor.id)
            .ok_or_else(|| ExprError::UnknownOperator {
                operator: operator.to_string(),
            })?;
        let resolved =
            ExpressionResolver::resolve_inner_with_budget(raw, environment, depth + 1, budget)?;
        AggregateEvaluator::evaluate_collection_resolved(id, resolved.as_ref(), budget)
    }

    fn shape<'a>(
        operator: &str,
        raw: &'a Value,
    ) -> Result<(&'a Value, Option<&'a Value>, Option<&'a Value>), ExprError> {
        let Some(map) = raw.as_object() else {
            return Ok((raw, None, None));
        };
        let from = map
            .get("from")
            .ok_or_else(|| ExprError::msg(format!("{operator} requires from")))?;
        Ok((from, map.get("where"), map.get("select")))
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering as CmpOrdering;
    use std::hash::{BuildHasher, RandomState};

    use serde_json::{Value, json};

    use super::{AggregateEvaluator, CanonicalBuckets, CanonicalHash, ExprError, MAX_ARRAY_ITEMS};
    use crate::{Environment, JsonValue};

    fn environment() -> Environment {
        Environment {
            event: json!({"items": [1, 2, 3], "objects": [{"n": 1}, {"n": 2}]}),
            ..Environment::default()
        }
    }

    #[test]
    fn minimum_and_maximum_preserve_large_integer_ordering() {
        let minimum = AggregateEvaluator::evaluate_aggregate(
            "$min",
            &json!([9_007_199_254_740_993_i64, 9_007_199_254_740_992_i64]),
            &environment().as_env(),
            0,
        )
        .expect("minimum evaluates");
        let maximum = AggregateEvaluator::evaluate_aggregate(
            "$max",
            &json!([i64::MAX - 1, i64::MAX]),
            &environment().as_env(),
            0,
        )
        .expect("maximum evaluates");

        assert_eq!(minimum, json!(9_007_199_254_740_992_i64));
        assert_eq!(maximum, json!(i64::MAX));
    }

    fn assert_redacted_message(error: &ExprError, reason: &str) {
        let ExprError::Message(message) = error else {
            panic!("expression validation uses a message error");
        };
        assert!(message.contains(reason));
        assert_eq!(error.to_string(), "<redacted>");
    }

    fn aggregate(operator: &str, raw: serde_json::Value) -> Result<serde_json::Value, ExprError> {
        let environment = environment();
        AggregateEvaluator::evaluate_aggregate(operator, &raw, &environment.as_env(), 0)
    }

    fn collection(operator: &str, raw: serde_json::Value) -> Result<serde_json::Value, ExprError> {
        let environment = environment();
        AggregateEvaluator::evaluate_collection(operator, &raw, &environment.as_env(), 0)
    }

    fn differential_corpus() -> Vec<Value> {
        let mut values = vec![
            json!(null),
            json!(false),
            json!(true),
            json!(""),
            json!("text"),
            json!([]),
            json!({}),
            json!(1),
            json!(1.0),
            json!(0.0),
            json!(-0.0),
            json!(9_007_199_254_740_992_i64),
            json!(9_007_199_254_740_993_i64),
            json!([1, 2]),
            json!([2, 1]),
            serde_json::from_str(r#"{"outer":{"b":2,"a":1},"last":0}"#)
                .expect("forward object parses"),
            serde_json::from_str(r#"{"last":0,"outer":{"a":1,"b":2}}"#)
                .expect("reversed object parses"),
        ];
        let mut state = 0x7f4a_7c15_u64;
        for index in 0..96_u64 {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let value = match state % 7 {
                0 => json!(state as i64),
                1 => json!(state as f64 / 10.0),
                2 => json!([state % 17, {"index": index % 11}]),
                3 => json!({"right": state % 13, "nested": [index % 7, "value"]}),
                4 => json!({"nested": [index % 7, "value"], "right": state % 13}),
                5 => json!(format!("value-{state:x}")),
                _ => json!(state & 1 == 0),
            };
            values.push(value.clone());
            if index % 5 == 0 {
                values.push(value);
            }
        }
        values
    }

    fn distinct_reference(items: &[Value]) -> Vec<Value> {
        let mut output = Vec::new();
        for item in items {
            if !output.iter().any(|existing| {
                JsonValue::canonicalize_json(existing) == JsonValue::canonicalize_json(item)
            }) {
                output.push(item.clone());
            }
        }
        output
    }

    fn collection_with_items(operator: &str, items: Vec<Value>, raw: Value) -> Value {
        let mut environment = environment();
        environment.event = json!({"items": items});
        AggregateEvaluator::evaluate_collection(operator, &raw, &environment.as_env(), 0)
            .expect("collection evaluates")
    }

    #[test]
    fn an_aggregate_over_too_many_items_is_rejected() {
        // Arrange
        let items: Vec<serde_json::Value> =
            (0..=MAX_ARRAY_ITEMS).map(|index| json!(index)).collect();
        let mut environment = environment();
        environment.event = json!({"items": items});

        // Act
        let aggregate_result = AggregateEvaluator::evaluate_aggregate(
            "$sum",
            &json!("@event.items"),
            &environment.as_env(),
            0,
        );
        let collection_result = AggregateEvaluator::evaluate_collection(
            "$slice",
            &json!({"from": "@event.items"}),
            &environment.as_env(),
            0,
        );

        // Assert
        assert!(matches!(
            aggregate_result,
            Err(ExprError::CollectionTooLarge { .. })
        ));
        assert!(matches!(
            collection_result,
            Err(ExprError::CollectionTooLarge { .. })
        ));
    }

    #[test]
    fn count_and_length_report_how_many_items_were_selected() {
        // Arrange
        let raw = json!("@event.items");

        // Act
        let count = aggregate("$count", raw.clone()).expect("aggregates");
        let length = aggregate("$length", raw).expect("aggregates");

        // Assert
        assert_eq!(count, json!(3));
        assert_eq!(length, json!(3));
    }

    #[test]
    fn aggregate_count_applies_where_and_resolves_select() {
        let raw = json!({
            "from": "@event.objects",
            "where": {"$gt": ["@item.n", 1]},
            "select": "@item.n"
        });

        let result =
            AggregateEvaluator::evaluate_aggregate("$count", &raw, &environment().as_env(), 0)
                .expect("count evaluates");

        assert_eq!(result, json!(1));
    }

    #[test]
    fn aggregate_count_preserves_select_errors() {
        let raw = json!({
            "from": "@event.items",
            "select": {"$divide": [1, 0]}
        });

        let result =
            AggregateEvaluator::evaluate_aggregate("$count", &raw, &environment().as_env(), 0);

        assert!(result.is_err());
    }

    #[test]
    fn aggregate_count_and_length_return_zero_for_empty_input() {
        let mut environment = environment();
        environment.event = json!({"items": []});

        let count = AggregateEvaluator::evaluate_aggregate(
            "$count",
            &json!("@event.items"),
            &environment.as_env(),
            0,
        )
        .expect("count evaluates");
        let length = AggregateEvaluator::evaluate_aggregate(
            "$length",
            &json!("@event.items"),
            &environment.as_env(),
            0,
        )
        .expect("length evaluates");

        assert_eq!(count, json!(0));
        assert_eq!(length, json!(0));
    }

    #[test]
    fn aggregate_count_accepts_the_array_limit_and_rejects_the_next_item() {
        let mut environment = environment();
        environment.event = json!({
            "items": (0..MAX_ARRAY_ITEMS).map(|index| json!(index)).collect::<Vec<_>>()
        });
        let at_limit = AggregateEvaluator::evaluate_aggregate(
            "$count",
            &json!("@event.items"),
            &environment.as_env(),
            0,
        )
        .expect("count at the limit evaluates");
        environment.event = json!({
            "items": (0..=MAX_ARRAY_ITEMS).map(|index| json!(index)).collect::<Vec<_>>()
        });
        let over_limit = AggregateEvaluator::evaluate_aggregate(
            "$count",
            &json!("@event.items"),
            &environment.as_env(),
            0,
        );

        assert_eq!(at_limit, json!(MAX_ARRAY_ITEMS));
        assert!(matches!(
            over_limit,
            Err(ExprError::CollectionTooLarge { .. })
        ));
    }

    #[test]
    fn sum_min_max_and_avg_reduce_the_selected_items() {
        // Arrange
        let raw = json!("@event.items");

        // Act
        let sum = aggregate("$sum", raw.clone()).expect("aggregates");
        let min = aggregate("$min", raw.clone()).expect("aggregates");
        let max = aggregate("$max", raw.clone()).expect("aggregates");
        let avg = aggregate("$avg", raw).expect("aggregates");

        // Assert
        assert_eq!(sum, json!(6));
        assert_eq!(min, json!(1));
        assert_eq!(max, json!(3));
        assert_eq!(avg, json!(2));
    }

    #[test]
    fn an_object_shape_supports_a_filter_and_a_projection() {
        // Arrange
        let raw = json!({
            "from": "@event.objects",
            "where": {"$gt": ["@item.n", 1]},
            "select": "@item.n"
        });

        // Act
        let sum = aggregate("$sum", raw).expect("aggregates");

        // Assert
        assert_eq!(sum, json!(2));
    }

    #[test]
    fn an_object_shape_requires_a_from_clause() {
        // Arrange
        let raw = json!({"where": true});

        // Act
        let result = aggregate("$sum", raw);

        // Assert
        assert_redacted_message(&result.expect_err("from clause is required"), "requires");
    }

    #[test]
    fn a_source_that_is_not_a_collection_is_rejected() {
        // Arrange
        let raw = json!("@event.items[0]");

        // Act
        let result = aggregate("$sum", raw);

        // Assert
        assert!(matches!(result, Err(ExprError::NotACollection { .. })));
    }

    #[test]
    fn an_unsupported_aggregate_is_rejected() {
        // Arrange
        let raw = json!("@event.items");

        // Act
        let result = aggregate("$nope", raw);

        // Assert
        assert!(matches!(
            result,
            Err(ExprError::UnknownOperator { operator }) if operator == "$nope"
        ));
    }

    #[test]
    fn an_average_over_no_items_is_null_and_an_extreme_over_no_items_too() {
        // Arrange
        let raw = json!({"from": "@event.items", "where": false});

        // Act
        let avg = aggregate("$avg", raw.clone()).expect("aggregates");
        let min = aggregate("$min", raw).expect("aggregates");

        // Assert
        assert_eq!(avg, json!(null));
        assert_eq!(min, json!(null));
    }

    #[test]
    fn a_non_numeric_item_is_reported_by_its_index() {
        // Arrange
        let mut environment = environment();
        environment.event = json!({"items": [1, "x"]});

        // Act
        let result = AggregateEvaluator::evaluate_aggregate(
            "$sum",
            &json!("@event.items"),
            &environment.as_env(),
            0,
        );

        // Assert
        assert!(matches!(
            result,
            Err(ExprError::NonNumericItem { index: 1 })
        ));
    }

    #[test]
    fn slice_takes_a_window_out_of_the_collection() {
        // Arrange
        let by_start = json!({"from": "@event.items", "start": 1, "count": 1});
        let by_offset = json!({"from": "@event.items", "offset": 2});
        let whole = json!({"from": "@event.items"});

        // Act
        let sliced = collection("$slice", by_start).expect("slices");
        let offset = collection("$slice", by_offset).expect("slices");
        let all = collection("$slice", whole).expect("slices");

        // Assert
        assert_eq!(sliced, json!([2]));
        assert_eq!(offset, json!([3]));
        assert_eq!(all, json!([1, 2, 3]));
    }

    #[test]
    fn distinct_removes_canonically_equal_duplicates() {
        // Arrange
        let mut environment = environment();
        environment.event = json!({"items": [{"a": 1, "b": 2}, {"b": 2, "a": 1}, {"a": 2}]});

        // Act
        let distinct = AggregateEvaluator::evaluate_collection(
            "$distinct",
            &json!({"from": "@event.items"}),
            &environment.as_env(),
            0,
        )
        .expect("distinct");

        // Assert
        assert_eq!(distinct.as_array().map(Vec::len), Some(2));
    }

    #[test]
    fn aggregate_distinct_hash_matches_the_reference_corpus() {
        let items = differential_corpus();
        let expected = distinct_reference(&items);
        let state = RandomState::new();
        let canonical: Vec<_> = items.iter().map(JsonValue::canonicalize_json).collect();
        for left in &canonical {
            for right in &canonical {
                if left == right {
                    assert_eq!(
                        state.hash_one(CanonicalHash(left)),
                        state.hash_one(CanonicalHash(right)),
                        "equal canonical values must hash equally"
                    );
                }
            }
        }

        let result = collection_with_items("$distinct", items, json!({"from": "@event.items"}));

        assert_eq!(result, Value::Array(expected));
    }

    #[test]
    fn distinct_hash_collisions_still_use_exact_equality() {
        let mut buckets = CanonicalBuckets::with_capacity(3);
        let mut kept = Vec::new();

        assert!(buckets.insert(7, json!("first"), &mut kept));
        assert!(buckets.insert(7, json!("second"), &mut kept));
        assert!(!buckets.insert(7, json!("first"), &mut kept));
        assert!(!buckets.insert(7, json!("second"), &mut kept));
        assert!(buckets.insert(7, json!("third"), &mut kept));

        assert_eq!(kept, vec![json!("first"), json!("second"), json!("third")]);
    }

    #[test]
    fn aggregate_sort_uses_the_typed_total_order_in_both_directions() {
        let items = differential_corpus();
        let ascending =
            collection_with_items("$sort", items.clone(), json!({"from": "@event.items"}));
        let descending = collection_with_items(
            "$sort",
            items.clone(),
            json!({"from": "@event.items", "order": "DESC"}),
        );

        let ascending = ascending.as_array().expect("ascending array");
        let descending = descending.as_array().expect("descending array");
        assert!(
            ascending
                .windows(2)
                .all(|pair| AggregateEvaluator::compare_json(&pair[0], &pair[1]).is_le())
        );
        assert!(
            descending
                .windows(2)
                .all(|pair| AggregateEvaluator::compare_json(&pair[0], &pair[1]).is_ge())
        );
    }

    #[test]
    fn sorting_compares_large_integers_exactly_against_floating_values() {
        let integer = json!(9_007_199_254_740_993_u64);
        let floating: Value =
            serde_json::from_str("9007199254740992.0").expect("floating JSON number parses");
        assert_eq!(
            AggregateEvaluator::compare_json(&integer, &floating),
            CmpOrdering::Greater
        );

        let sorted = collection_with_items(
            "$sort",
            vec![integer.clone(), floating.clone()],
            json!({"from": "@event.items"}),
        );
        assert_eq!(sorted, json!([floating, integer]));
    }

    #[test]
    fn sort_orders_the_collection_and_can_reverse_it() {
        // Arrange
        let mut environment = environment();
        environment.event = json!({"items": [3, 1, 2]});
        let ascending = json!({"from": "@event.items"});
        let descending = json!({"from": "@event.items", "order": "desc"});

        // Act
        let sorted =
            AggregateEvaluator::evaluate_collection("$sort", &ascending, &environment.as_env(), 0)
                .expect("sorts");
        let reversed =
            AggregateEvaluator::evaluate_collection("$sort", &descending, &environment.as_env(), 0)
                .expect("sorts");

        // Assert
        assert_eq!(sorted, json!([1, 2, 3]));
        assert_eq!(reversed, json!([3, 2, 1]));
    }

    #[test]
    fn sort_uses_numeric_order_and_preserves_stable_ties() {
        let raw = json!({
            "from": "@event.items",
            "by": "score"
        });
        let mut environment = environment();
        environment.event = json!({"items": [
            {"id": "ten", "score": 10},
            {"id": "first-two", "score": 2},
            {"id": "second-two", "score": 2}
        ]});

        let sorted =
            AggregateEvaluator::evaluate_collection("$sort", &raw, &environment.as_env(), 0)
                .expect("sorts by a path");

        assert_eq!(
            sorted,
            json!([
                {"id": "first-two", "score": 2},
                {"id": "second-two", "score": 2},
                {"id": "ten", "score": 10}
            ])
        );
    }

    #[test]
    fn sort_supports_multiple_paths_and_explicit_null_placement() {
        let raw = json!({
            "from": "@event.items",
            "by": [
                {"path": "group", "order": "ASC", "nulls": "LAST"},
                {"path": "score", "order": "DESC"}
            ]
        });
        let mut environment = environment();
        environment.event = json!({"items": [
            {"id": "missing", "score": 100},
            {"id": "a-low", "group": "a", "score": 2},
            {"id": "b", "group": "b", "score": 1},
            {"id": "a-high", "group": "a", "score": 10}
        ]});

        let sorted =
            AggregateEvaluator::evaluate_collection("$sort", &raw, &environment.as_env(), 0)
                .expect("sorts by ordered paths");

        assert_eq!(
            sorted,
            json!([
                {"id": "a-high", "group": "a", "score": 10},
                {"id": "a-low", "group": "a", "score": 2},
                {"id": "b", "group": "b", "score": 1},
                {"id": "missing", "score": 100}
            ])
        );
    }

    #[test]
    fn a_collection_operator_requires_an_object_with_a_from_clause() {
        // Arrange
        let not_an_object = json!("@event.items");
        let without_from = json!({"count": 1});
        let not_a_collection = json!({"from": "@event.items[0]"});

        // Act
        let shape_result = collection("$slice", not_an_object);
        let from_result = collection("$slice", without_from);
        let source_result = collection("$slice", not_a_collection);

        // Assert
        assert!(matches!(
            shape_result,
            Err(ExprError::OperatorField { operator: "$slice", field, .. })
                if field == "<object>"
        ));
        assert!(matches!(
            from_result,
            Err(ExprError::OperatorField { operator: "$slice", field, .. })
                if field == "from"
        ));
        assert!(matches!(
            source_result,
            Err(ExprError::OperatorField { operator: "$slice", field, .. })
                if field == "from"
        ));
    }

    #[test]
    fn an_unsupported_collection_operator_is_rejected() {
        // Arrange
        let raw = json!({"from": "@event.items"});

        // Act
        let result = collection("$nope", raw);

        // Assert
        assert!(matches!(
            result,
            Err(ExprError::UnknownOperator { operator }) if operator == "$nope"
        ));
    }
}
