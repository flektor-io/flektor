mod collections;
mod formats;
mod numeric;
mod objects;
mod statistics;
mod template;
mod text;

use std::borrow::Cow;

use serde_json::Value;

use crate::{Env, EvaluationBudget, ExprError, ExpressionResolver, OperatorId};

pub(crate) use collections::{partition_values, projected_result, unique_by_pairs};
pub(crate) use objects::mapping_values;
pub(crate) use template::{TemplatePart, compile_template, evaluate_resolved as evaluate_template};

pub(crate) fn handles(id: OperatorId) -> bool {
    matches!(
        id,
        OperatorId::AvgBy
            | OperatorId::BitAnd
            | OperatorId::BitNot
            | OperatorId::BitOr
            | OperatorId::BitXor
            | OperatorId::Capitalize
            | OperatorId::Chunk
            | OperatorId::ConstantTimeEq
            | OperatorId::Crc32
            | OperatorId::CsvFormat
            | OperatorId::CsvParse
            | OperatorId::Default
            | OperatorId::Diff
            | OperatorId::Difference
            | OperatorId::FlattenObject
            | OperatorId::FormatNumber
            | OperatorId::Gcd
            | OperatorId::Intersect
            | OperatorId::LengthBytes
            | OperatorId::LengthGraphemes
            | OperatorId::Lcm
            | OperatorId::MapKeys
            | OperatorId::MapValues
            | OperatorId::Mask
            | OperatorId::MaxBy
            | OperatorId::Median
            | OperatorId::MergeDeep
            | OperatorId::MinBy
            | OperatorId::Mode
            | OperatorId::Normalize
            | OperatorId::Omit
            | OperatorId::PadEnd
            | OperatorId::PadStart
            | OperatorId::ParseNumber
            | OperatorId::Partition
            | OperatorId::Percent
            | OperatorId::Percentile
            | OperatorId::Pow
            | OperatorId::QueryBuild
            | OperatorId::QueryParse
            | OperatorId::Range
            | OperatorId::Ratio
            | OperatorId::Reduce
            | OperatorId::RegexMatchAll
            | OperatorId::RegexReplace
            | OperatorId::RegexSplit
            | OperatorId::Rename
            | OperatorId::Repeat
            | OperatorId::Set
            | OperatorId::ShiftLeft
            | OperatorId::ShiftRight
            | OperatorId::Slugify
            | OperatorId::Sqrt
            | OperatorId::Stddev
            | OperatorId::SumBy
            | OperatorId::Switch
            | OperatorId::Template
            | OperatorId::Truncate
            | OperatorId::Union
            | OperatorId::UniqueBy
            | OperatorId::Unflatten
            | OperatorId::UriParse
            | OperatorId::UuidV5
            | OperatorId::Variance
            | OperatorId::Xor
            | OperatorId::Xxhash
            | OperatorId::XmlParse
            | OperatorId::Zip
    )
}

pub(crate) fn evaluate_raw(
    id: OperatorId,
    raw: &Value,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    if id == OperatorId::Xor {
        return objects::evaluate_pair_raw(id, raw, environment, depth, budget);
    }
    if collections::needs_iteration_scope(id) {
        return collections::evaluate_raw(id, raw, environment, depth, budget);
    }
    if matches!(id, OperatorId::MapKeys | OperatorId::MapValues) {
        return objects::evaluate_mapping_raw(id, raw, environment, depth, budget);
    }
    let resolved =
        ExpressionResolver::resolve_inner_with_budget(raw, environment, depth + 1, budget)?;
    evaluate_resolved(id, resolved.as_ref(), budget)
}

pub(crate) fn evaluate_resolved(
    id: OperatorId,
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    match id {
        OperatorId::Union
        | OperatorId::Intersect
        | OperatorId::Difference
        | OperatorId::UniqueBy
        | OperatorId::Chunk
        | OperatorId::Zip
        | OperatorId::Range
        | OperatorId::Partition
        | OperatorId::SumBy
        | OperatorId::AvgBy
        | OperatorId::MinBy
        | OperatorId::MaxBy
        | OperatorId::Reduce => collections::evaluate_resolved(id, raw, budget),
        OperatorId::Median
        | OperatorId::Percentile
        | OperatorId::Variance
        | OperatorId::Stddev
        | OperatorId::Mode => statistics::evaluate(id, raw, budget),
        OperatorId::Template => template::evaluate_resolved(raw, None, budget),
        OperatorId::PadStart
        | OperatorId::PadEnd
        | OperatorId::Repeat
        | OperatorId::LengthBytes
        | OperatorId::LengthGraphemes
        | OperatorId::Normalize
        | OperatorId::Mask
        | OperatorId::Capitalize
        | OperatorId::Truncate
        | OperatorId::Slugify
        | OperatorId::RegexMatchAll
        | OperatorId::RegexReplace
        | OperatorId::RegexSplit => text::evaluate(id, raw, budget),
        OperatorId::Pow
        | OperatorId::Sqrt
        | OperatorId::FormatNumber
        | OperatorId::ParseNumber
        | OperatorId::Percent
        | OperatorId::Ratio
        | OperatorId::Gcd
        | OperatorId::Lcm
        | OperatorId::BitAnd
        | OperatorId::BitOr
        | OperatorId::BitXor
        | OperatorId::BitNot
        | OperatorId::ShiftLeft
        | OperatorId::ShiftRight => numeric::evaluate(id, raw, budget),
        OperatorId::Omit
        | OperatorId::Set
        | OperatorId::MergeDeep
        | OperatorId::Rename
        | OperatorId::FlattenObject
        | OperatorId::Unflatten
        | OperatorId::Diff
        | OperatorId::Switch
        | OperatorId::Default
        | OperatorId::Xor => objects::evaluate(id, raw, budget),
        OperatorId::CsvParse
        | OperatorId::CsvFormat
        | OperatorId::XmlParse
        | OperatorId::QueryParse
        | OperatorId::QueryBuild
        | OperatorId::UriParse
        | OperatorId::UuidV5
        | OperatorId::Crc32
        | OperatorId::Xxhash
        | OperatorId::ConstantTimeEq => formats::evaluate(id, raw, budget),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(crate) fn evaluate_fixed(
    id: OperatorId,
    arguments: &[Cow<'_, Value>],
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let first = arguments.first().ok_or(ExprError::OperatorArity {
        operator: id.name(),
        expected: "the declared number of arguments",
    })?;
    match id {
        OperatorId::BitNot
        | OperatorId::Sqrt
        | OperatorId::LengthBytes
        | OperatorId::LengthGraphemes
        | OperatorId::Capitalize
        | OperatorId::Slugify
        | OperatorId::FlattenObject
        | OperatorId::Unflatten
        | OperatorId::CsvParse
        | OperatorId::XmlParse
        | OperatorId::QueryParse
        | OperatorId::QueryBuild
        | OperatorId::UriParse
        | OperatorId::Crc32
        | OperatorId::Xxhash => evaluate_unary(id, first.as_ref(), budget),
        OperatorId::Union | OperatorId::Intersect | OperatorId::Difference | OperatorId::Zip => {
            let second = arguments.get(1).ok_or(ExprError::OperatorArity {
                operator: id.name(),
                expected: "two arguments",
            })?;
            collections::evaluate_pair(id, first.as_ref(), second.as_ref(), budget)
        }
        OperatorId::Pow
        | OperatorId::Gcd
        | OperatorId::Lcm
        | OperatorId::BitAnd
        | OperatorId::BitOr
        | OperatorId::BitXor
        | OperatorId::ShiftLeft
        | OperatorId::ShiftRight => {
            let second = arguments.get(1).ok_or(ExprError::OperatorArity {
                operator: id.name(),
                expected: "two arguments",
            })?;
            numeric::evaluate_pair(id, first.as_ref(), second.as_ref())
        }
        OperatorId::Diff | OperatorId::Default | OperatorId::Xor => {
            let second = arguments.get(1).ok_or(ExprError::OperatorArity {
                operator: id.name(),
                expected: "two arguments",
            })?;
            objects::evaluate_pair(id, first.as_ref(), second.as_ref(), budget)
        }
        OperatorId::UuidV5 | OperatorId::ConstantTimeEq => {
            let second = arguments.get(1).ok_or(ExprError::OperatorArity {
                operator: id.name(),
                expected: "two arguments",
            })?;
            formats::evaluate_pair(id, first.as_ref(), second.as_ref(), budget)
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

fn evaluate_unary(
    id: OperatorId,
    value: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    match id {
        OperatorId::BitNot | OperatorId::Sqrt => numeric::evaluate_unary(id, value),
        OperatorId::LengthBytes
        | OperatorId::LengthGraphemes
        | OperatorId::Capitalize
        | OperatorId::Slugify => text::evaluate_unary(id, value, budget),
        OperatorId::FlattenObject | OperatorId::Unflatten => {
            objects::evaluate_unary(id, value, budget)
        }
        OperatorId::CsvParse
        | OperatorId::XmlParse
        | OperatorId::QueryParse
        | OperatorId::QueryBuild
        | OperatorId::UriParse
        | OperatorId::Crc32
        | OperatorId::Xxhash => formats::evaluate_unary(id, value, budget),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}
