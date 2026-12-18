use chrono::{
    DateTime, Datelike, Days, Duration, FixedOffset, LocalResult, NaiveDate, NaiveDateTime,
    NaiveTime, SecondsFormat, TimeZone, Timelike, Utc, Weekday,
};
use chrono_tz::{IANA_TZDB_VERSION, Tz};
use serde_json::{Map, Number, Value};
use std::cmp::Ordering;
use std::str::FromStr;

use crate::{Env, EvaluationBudget, ExprError, ExpressionResolver, OperatorId};

/// Version of the IANA time-zone database used by date and time operators.
pub const TIME_ZONE_DATABASE_VERSION: &str = IANA_TZDB_VERSION;

const MAX_DATE_TEXT_BYTES: usize = 32;
const MAX_INSTANT_TEXT_BYTES: usize = 64;
const MAX_DURATION_TEXT_BYTES: usize = 64;
const MAX_PATTERN_BYTES: usize = 64;
const MAX_ZONE_NAME_BYTES: usize = 255;
const MAX_HOLIDAY_DATES: usize = 10_000;
const MIN_SUPPORTED_YEAR: i32 = 0;
const MAX_SUPPORTED_YEAR: i32 = 9_999;

#[derive(Clone, Copy, Debug)]
struct IsoDuration {
    calendar_months: i64,
    calendar_days: i64,
    elapsed_seconds: i64,
    elapsed_nanos: i64,
}

pub(super) fn handles(id: OperatorId) -> bool {
    matches!(
        id,
        OperatorId::AddBusinessDays
            | OperatorId::DateAddDays
            | OperatorId::DateAddMonths
            | OperatorId::DateAddYears
            | OperatorId::DateCompare
            | OperatorId::DateDiff
            | OperatorId::DateFormat
            | OperatorId::DateParse
            | OperatorId::DayOfWeek
            | OperatorId::DaysInMonth
            | OperatorId::EndOfMonth
            | OperatorId::EpochToTime
            | OperatorId::IsLeapYear
            | OperatorId::IsoWeek
            | OperatorId::StartOfMonth
            | OperatorId::TimeAdd
            | OperatorId::TimeBetween
            | OperatorId::TimeCompare
            | OperatorId::TimeDiff
            | OperatorId::TimeFormat
            | OperatorId::TimeParse
            | OperatorId::TimeToEpoch
            | OperatorId::TimeTruncate
            | OperatorId::ToZone
    )
}

pub(super) fn evaluate_raw(
    id: OperatorId,
    raw: &Value,
    environment: &Env<'_>,
    depth: usize,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let resolved =
        ExpressionResolver::resolve_inner_with_budget(raw, environment, depth + 1, budget)?;
    evaluate_resolved(id, resolved.as_ref(), budget)
}

pub(super) fn evaluate_resolved(
    id: OperatorId,
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    budget.charge_steps(1)?;
    let fields = object_fields(raw, id)?;
    match id {
        OperatorId::AddBusinessDays => add_business_days(fields, id, budget),
        OperatorId::DateAddDays => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            let days = integer_field(fields, id, "days")?;
            let result = shift_days(date, days)
                .ok_or_else(|| invalid(id, "value", "calendar arithmetic overflow"))?;
            Ok(tagged_date(result))
        }
        OperatorId::DateAddMonths => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            let months = integer_field(fields, id, "months")?;
            Ok(Value::String(format_date(add_months(date, months, id)?)?))
        }
        OperatorId::DateAddYears => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            let years = integer_field(fields, id, "years")?;
            let months = years
                .checked_mul(12)
                .ok_or_else(|| invalid(id, "years", "is outside the supported range"))?;
            Ok(Value::String(format_date(add_months(date, months, id)?)?))
        }
        OperatorId::DateCompare => {
            let left = parse_date(required(fields, id, "left")?, id)?;
            let right = parse_date(required(fields, id, "right")?, id)?;
            Ok(Value::Number(Number::from(ordering_number(
                left.cmp(&right),
            ))))
        }
        OperatorId::DateDiff => date_diff(fields, id),
        OperatorId::DateFormat => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            let format = text(fields, id, "format")?;
            let formatted = match format {
                "YYYY-MM-DD" => date.format("%Y-%m-%d").to_string(),
                "DD/MM/YYYY" => date.format("%d/%m/%Y").to_string(),
                "YYYYMMDD" => date.format("%Y%m%d").to_string(),
                _ => return Err(invalid(id, "format", "is not a supported date format")),
            };
            Ok(output_text(formatted))
        }
        OperatorId::DateParse => {
            let value = text(fields, id, "value")?;
            let format = text(fields, id, "format")?;
            Ok(tagged_date(parse_date_text(value, format)?))
        }
        OperatorId::DayOfWeek => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            Ok(Value::Number(Number::from(
                date.weekday().number_from_monday(),
            )))
        }
        OperatorId::DaysInMonth => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            Ok(Value::Number(Number::from(days_in_month(
                date.year(),
                date.month(),
            ))))
        }
        OperatorId::EndOfMonth => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            let last = date
                .with_day(days_in_month(date.year(), date.month()))
                .ok_or_else(|| invalid(id, "value", "is outside the supported date range"))?;
            Ok(Value::String(format_date(last)?))
        }
        OperatorId::EpochToTime => epoch_to_time(fields, id),
        OperatorId::IsLeapYear => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            Ok(Value::Bool(is_leap_year(date.year())))
        }
        OperatorId::IsoWeek => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            let week = date.iso_week();
            let mut result = Map::new();
            result.insert("weekYear".into(), Value::Number(Number::from(week.year())));
            result.insert("week".into(), Value::Number(Number::from(week.week())));
            Ok(Value::Object(result))
        }
        OperatorId::StartOfMonth => {
            let date = parse_date(required(fields, id, "value")?, id)?;
            let first = date
                .with_day(1)
                .ok_or_else(|| invalid(id, "value", "is outside the supported date range"))?;
            Ok(Value::String(format_date(first)?))
        }
        OperatorId::TimeAdd => time_add(fields, id),
        OperatorId::TimeBetween => time_between(fields, id),
        OperatorId::TimeCompare => time_compare(fields, id),
        OperatorId::TimeDiff => time_diff(fields, id),
        OperatorId::TimeFormat => time_format(fields, id),
        OperatorId::TimeParse => time_parse(fields, id),
        OperatorId::TimeToEpoch => time_to_epoch(fields, id),
        OperatorId::TimeTruncate => time_truncate(fields, id),
        OperatorId::ToZone => to_zone(fields, id),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().into(),
        }),
    }
}

pub(super) fn validate_zone_field(
    id: OperatorId,
    field: &str,
    value: &Value,
) -> Result<(), ExprError> {
    if !is_zone_field(id, field) {
        return Ok(());
    }
    let Some(zone) = value.as_str() else {
        return Ok(());
    };
    if zone.trim_start().starts_with('@') {
        return Ok(());
    }
    parse_zone(zone)
        .map(|_| ())
        .map_err(|_| ExprError::OperatorField {
            operator: id.name(),
            field: field.to_string(),
            issue: "must name a known IANA time zone",
        })
}

pub(super) fn is_zone_field(id: OperatorId, field: &str) -> bool {
    field == "zone"
        && matches!(
            id,
            OperatorId::TimeAdd
                | OperatorId::TimeFormat
                | OperatorId::TimeParse
                | OperatorId::TimeTruncate
                | OperatorId::ToZone
        )
}

pub(super) fn parse_date(value: &Value, id: OperatorId) -> Result<NaiveDate, ExprError> {
    let text = value
        .as_str()
        .or_else(|| {
            value
                .as_object()
                .and_then(|object| object.get("__flektor_date"))
                .and_then(Value::as_str)
        })
        .ok_or_else(|| invalid(id, "value", "must be a YYYY-MM-DD date or tagged date"))?;
    parse_date_string(text, id, "value")
}

pub(super) fn tagged_date(date: NaiveDate) -> Value {
    let mut object = Map::new();
    object.insert(
        "__flektor_date".into(),
        Value::String(date.format("%Y-%m-%d").to_string()),
    );
    Value::Object(object)
}

pub(super) fn date_format_is_supported(format: &str) -> bool {
    matches!(format, "YYYY-MM-DD" | "DD/MM/YYYY" | "YYYYMMDD")
}

pub(super) fn parse_date_text(value: &str, format: &str) -> Result<NaiveDate, ExprError> {
    if !date_format_is_supported(format) || value.len() > MAX_DATE_TEXT_BYTES {
        return Err(ExprError::msg(
            "$dateParse received an unsupported date or format",
        ));
    }
    let pattern = match format {
        "YYYY-MM-DD" => "%Y-%m-%d",
        "DD/MM/YYYY" => "%d/%m/%Y",
        "YYYYMMDD" => "%Y%m%d",
        _ => {
            return Err(ExprError::msg(
                "$dateParse received an unsupported date format",
            ));
        }
    };
    let date = NaiveDate::parse_from_str(value, pattern)
        .map_err(|_| ExprError::msg("$dateParse received an invalid date"))?;
    Ok(date)
}

fn object_fields(raw: &Value, id: OperatorId) -> Result<&Map<String, Value>, ExprError> {
    raw.as_object()
        .ok_or_else(|| invalid(id, "<object>", "must be an object"))
}

fn required<'a>(
    fields: &'a Map<String, Value>,
    id: OperatorId,
    field: &'static str,
) -> Result<&'a Value, ExprError> {
    fields
        .get(field)
        .ok_or_else(|| invalid(id, field, "is required"))
}

fn text<'a>(
    fields: &'a Map<String, Value>,
    id: OperatorId,
    field: &'static str,
) -> Result<&'a str, ExprError> {
    required(fields, id, field)?
        .as_str()
        .ok_or_else(|| invalid(id, field, "must be a string"))
}

fn optional_text<'a>(
    fields: &'a Map<String, Value>,
    id: OperatorId,
    field: &'static str,
) -> Result<Option<&'a str>, ExprError> {
    fields
        .get(field)
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| invalid(id, field, "must be a string"))
        })
        .transpose()
}

fn integer_field(
    fields: &Map<String, Value>,
    id: OperatorId,
    field: &'static str,
) -> Result<i64, ExprError> {
    required(fields, id, field)?
        .as_i64()
        .ok_or_else(|| invalid(id, field, "must be a 64-bit integer"))
}

fn invalid(id: OperatorId, field: &'static str, issue: &'static str) -> ExprError {
    ExprError::OperatorField {
        operator: id.name(),
        field: field.into(),
        issue,
    }
}

fn parse_date_string(
    value: &str,
    id: OperatorId,
    field: &'static str,
) -> Result<NaiveDate, ExprError> {
    if value.len() != 10
        || value.as_bytes().get(4) != Some(&b'-')
        || value.as_bytes().get(7) != Some(&b'-')
    {
        return Err(invalid(id, field, "must use YYYY-MM-DD"));
    }
    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .map_err(|_| invalid(id, field, "must be a valid calendar date"))?;
    Ok(date)
}

fn validate_year(year: i32, id: OperatorId, field: &'static str) -> Result<(), ExprError> {
    if !(MIN_SUPPORTED_YEAR..=MAX_SUPPORTED_YEAR).contains(&year) {
        return Err(invalid(id, field, "year is outside 0000 through 9999"));
    }
    Ok(())
}

fn format_date(date: NaiveDate) -> Result<String, ExprError> {
    if !(MIN_SUPPORTED_YEAR..=MAX_SUPPORTED_YEAR).contains(&date.year()) {
        return Err(ExprError::msg(
            "date result is outside the supported year range",
        ));
    }
    Ok(date.format("%Y-%m-%d").to_string())
}

fn add_months(date: NaiveDate, months: i64, id: OperatorId) -> Result<NaiveDate, ExprError> {
    let source_month = i64::from(date.year()) * 12 + i64::from(date.month0());
    let destination = source_month
        .checked_add(months)
        .ok_or_else(|| invalid(id, "value", "calendar arithmetic overflow"))?;
    let year = destination.div_euclid(12);
    let month = destination.rem_euclid(12) as u32 + 1;
    if !(i64::from(MIN_SUPPORTED_YEAR)..=i64::from(MAX_SUPPORTED_YEAR)).contains(&year) {
        return Err(invalid(id, "value", "calendar arithmetic overflow"));
    }
    let day = date.day().min(days_in_month(year as i32, month));
    NaiveDate::from_ymd_opt(year as i32, month, day)
        .ok_or_else(|| invalid(id, "value", "calendar arithmetic overflow"))
}

fn date_diff(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let from = parse_date(required(fields, id, "from")?, id)?;
    let to = parse_date(required(fields, id, "to")?, id)?;
    let unit = optional_text(fields, id, "unit")?.unwrap_or("days");
    let result = match unit {
        "days" => i64::from(to.num_days_from_ce()) - i64::from(from.num_days_from_ce()),
        "months" => {
            let from = i64::from(from.year()) * 12 + i64::from(from.month0());
            let to = i64::from(to.year()) * 12 + i64::from(to.month0());
            to - from
        }
        "years" => {
            let from = i64::from(from.year()) * 12 + i64::from(from.month0());
            let to = i64::from(to.year()) * 12 + i64::from(to.month0());
            (to - from) / 12
        }
        _ => return Err(invalid(id, "unit", "must be days, months, or years")),
    };
    Ok(Value::Number(Number::from(result)))
}

fn is_leap_year(year: i32) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

fn parse_instant(
    value: &str,
    id: OperatorId,
    field: &'static str,
) -> Result<DateTime<FixedOffset>, ExprError> {
    if value.len() > MAX_INSTANT_TEXT_BYTES {
        return Err(invalid(id, field, "exceeds the RFC 3339 input limit"));
    }
    let instant = DateTime::parse_from_rfc3339(value)
        .map_err(|_| invalid(id, field, "must be a valid RFC 3339 instant with an offset"))?;
    validate_year(instant.year(), id, field)?;
    validate_year(instant.with_timezone(&Utc).year(), id, field)?;
    if instant.timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err(invalid(id, field, "must not contain a leap second"));
    }
    Ok(instant)
}

fn format_utc(instant: DateTime<Utc>) -> String {
    instant.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn parse_zone(value: &str) -> Result<Tz, ExprError> {
    if value.is_empty() || value.len() > MAX_ZONE_NAME_BYTES {
        return Err(ExprError::msg("time zone name is invalid"));
    }
    Tz::from_str(value).map_err(|_| ExprError::msg("unknown IANA time zone"))
}

fn field_zone(fields: &Map<String, Value>, id: OperatorId) -> Result<Tz, ExprError> {
    match optional_text(fields, id, "zone")? {
        Some(value) => {
            parse_zone(value).map_err(|_| invalid(id, "zone", "must name a known IANA time zone"))
        }
        None => Ok(Tz::UTC),
    }
}

fn localize(
    zone: Tz,
    local: NaiveDateTime,
    id: OperatorId,
    field: &'static str,
) -> Result<DateTime<Tz>, ExprError> {
    match zone.from_local_datetime(&local) {
        LocalResult::Single(value) => Ok(value),
        LocalResult::Ambiguous(_, _) => {
            Err(invalid(id, field, "resolves to an ambiguous local time"))
        }
        LocalResult::None => Err(invalid(id, field, "resolves to a nonexistent local time")),
    }
}

fn output_text(value: String) -> Value {
    Value::String(value)
}

fn time_parse(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let value = text(fields, id, "value")?;
    if value.len() > MAX_INSTANT_TEXT_BYTES {
        return Err(invalid(id, "value", "exceeds the time input limit"));
    }
    let format = optional_text(fields, id, "format")?.unwrap_or("RFC3339");
    if format.len() > MAX_PATTERN_BYTES {
        return Err(invalid(id, "format", "exceeds the pattern limit"));
    }
    if format == "RFC3339" {
        return Ok(output_text(format_utc(
            parse_instant(value, id, "value")?.with_timezone(&Utc),
        )));
    }
    let (pattern, has_offset) = pattern(format)
        .ok_or_else(|| invalid(id, "format", "is not a supported date-time pattern"))?;
    if format == "YYYY-MM-DD" {
        let zone = optional_text(fields, id, "zone")?
            .ok_or_else(|| invalid(id, "zone", "is required when the pattern has no offset"))?;
        let zone = parse_zone(zone)
            .map_err(|_| invalid(id, "zone", "must name a known IANA time zone"))?;
        let date = NaiveDate::parse_from_str(value, pattern)
            .map_err(|_| invalid(id, "value", "does not match the date pattern"))?;
        validate_year(date.year(), id, "value")?;
        let instant =
            localize(zone, date.and_time(NaiveTime::MIN), id, "value")?.with_timezone(&Utc);
        validate_year(instant.year(), id, "value")?;
        return Ok(output_text(format_utc(instant)));
    }
    if has_offset {
        let instant = DateTime::parse_from_str(value, pattern)
            .map_err(|_| invalid(id, "value", "does not match the date-time pattern"))?;
        validate_year(instant.year(), id, "value")?;
        validate_year(instant.with_timezone(&Utc).year(), id, "value")?;
        if instant.timestamp_subsec_nanos() >= 1_000_000_000 {
            return Err(invalid(id, "value", "must not contain a leap second"));
        }
        return Ok(output_text(format_utc(instant.with_timezone(&Utc))));
    }
    let zone = optional_text(fields, id, "zone")?
        .ok_or_else(|| invalid(id, "zone", "is required when the pattern has no offset"))?;
    let zone =
        parse_zone(zone).map_err(|_| invalid(id, "zone", "must name a known IANA time zone"))?;
    let local = NaiveDateTime::parse_from_str(value, pattern)
        .map_err(|_| invalid(id, "value", "does not match the date-time pattern"))?;
    validate_year(local.year(), id, "value")?;
    if local.nanosecond() >= 1_000_000_000 {
        return Err(invalid(id, "value", "must not contain a leap second"));
    }
    let instant = localize(zone, local, id, "value")?.with_timezone(&Utc);
    validate_year(instant.year(), id, "value")?;
    Ok(output_text(format_utc(instant)))
}

fn time_format(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let instant = parse_instant(text(fields, id, "value")?, id, "value")?;
    let zone = field_zone(fields, id)?;
    let local = instant.with_timezone(&zone);
    validate_year(local.year(), id, "value")?;
    let format = text(fields, id, "format")?;
    if format.len() > MAX_PATTERN_BYTES {
        return Err(invalid(id, "format", "exceeds the pattern limit"));
    }
    if format == "RFC3339" {
        return Ok(output_text(
            local.to_rfc3339_opts(SecondsFormat::AutoSi, true),
        ));
    }
    let (pattern, _) = pattern(format)
        .ok_or_else(|| invalid(id, "format", "is not a supported date-time pattern"))?;
    Ok(output_text(local.format(pattern).to_string()))
}

fn pattern(value: &str) -> Option<(&'static str, bool)> {
    match value {
        "YYYY-MM-DD" => Some(("%Y-%m-%d", false)),
        "YYYY-MM-DDTHH:mm:ss" => Some(("%Y-%m-%dT%H:%M:%S", false)),
        "YYYY-MM-DDTHH:mm:ss.SSS" => Some(("%Y-%m-%dT%H:%M:%S%.3f", false)),
        "YYYY-MM-DDTHH:mm:ss.SSSSSS" => Some(("%Y-%m-%dT%H:%M:%S%.6f", false)),
        "YYYY-MM-DDTHH:mm:ss.SSSSSSSSS" => Some(("%Y-%m-%dT%H:%M:%S%.9f", false)),
        "YYYY-MM-DDTHH:mm:ssZ" => Some(("%Y-%m-%dT%H:%M:%S%:z", true)),
        "YYYY-MM-DDTHH:mm:ss.SSSZ" => Some(("%Y-%m-%dT%H:%M:%S%.3f%:z", true)),
        "YYYY-MM-DDTHH:mm:ss.SSSSSSZ" => Some(("%Y-%m-%dT%H:%M:%S%.6f%:z", true)),
        "YYYY-MM-DDTHH:mm:ss.SSSSSSSSSZ" => Some(("%Y-%m-%dT%H:%M:%S%.9f%:z", true)),
        _ => None,
    }
}

fn time_compare(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let left = parse_instant(text(fields, id, "left")?, id, "left")?;
    let right = parse_instant(text(fields, id, "right")?, id, "right")?;
    Ok(Value::Number(Number::from(ordering_number(
        left.cmp(&right),
    ))))
}

fn time_between(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let value = parse_instant(text(fields, id, "value")?, id, "value")?;
    let start = parse_instant(text(fields, id, "start")?, id, "start")?;
    let end = parse_instant(text(fields, id, "end")?, id, "end")?;
    if start > end {
        return Err(invalid(id, "end", "must not be before start"));
    }
    Ok(Value::Bool(start <= value && value <= end))
}

fn ordering_number(ordering: Ordering) -> i8 {
    match ordering {
        Ordering::Less => -1,
        Ordering::Equal => 0,
        Ordering::Greater => 1,
    }
}

fn time_diff(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let from = parse_instant(text(fields, id, "from")?, id, "from")?;
    let to = parse_instant(text(fields, id, "to")?, id, "to")?;
    let unit = optional_text(fields, id, "unit")?.unwrap_or("seconds");
    let divisor = match unit {
        "nanoseconds" => 1_i128,
        "microseconds" => 1_000,
        "milliseconds" => 1_000_000,
        "seconds" => 1_000_000_000,
        "minutes" => 60_000_000_000,
        "hours" => 3_600_000_000_000,
        "days" => 86_400_000_000_000,
        "weeks" => 604_800_000_000_000,
        _ => return Err(invalid(id, "unit", "is not a supported elapsed time unit")),
    };
    let difference = epoch_nanoseconds(to) - epoch_nanoseconds(from);
    let truncated = difference / divisor;
    let result = i64::try_from(truncated)
        .map_err(|_| invalid(id, "to", "difference is outside the integer result range"))?;
    Ok(Value::Number(Number::from(result)))
}

fn epoch_nanoseconds(value: DateTime<FixedOffset>) -> i128 {
    i128::from(value.timestamp()) * 1_000_000_000 + i128::from(value.timestamp_subsec_nanos())
}

fn time_add(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let instant = parse_instant(text(fields, id, "value")?, id, "value")?;
    let duration = parse_duration(text(fields, id, "duration")?, id)?;
    let zone = field_zone(fields, id)?;
    let local = instant.with_timezone(&zone).naive_local();
    let date = add_months(local.date(), duration.calendar_months, id)?;
    let date = shift_days(date, duration.calendar_days)
        .ok_or_else(|| invalid(id, "duration", "calendar arithmetic overflow"))?;
    validate_year(date.year(), id, "duration")?;
    let local_result = localize(zone, date.and_time(local.time()), id, "duration")?;
    let utc_local = local_result.with_timezone(&Utc).naive_utc();
    let whole_days = duration.elapsed_seconds.div_euclid(86_400);
    let remainder_seconds = duration.elapsed_seconds.rem_euclid(86_400);
    let utc_date = shift_days(utc_local.date(), whole_days)
        .ok_or_else(|| invalid(id, "duration", "instant arithmetic overflow"))?;
    let adjusted = utc_date
        .and_time(utc_local.time())
        .checked_add_signed(Duration::seconds(remainder_seconds))
        .and_then(|value| value.checked_add_signed(Duration::nanoseconds(duration.elapsed_nanos)))
        .ok_or_else(|| invalid(id, "duration", "instant arithmetic overflow"))?;
    validate_year(adjusted.year(), id, "duration")?;
    Ok(output_text(format_utc(adjusted.and_utc())))
}

fn parse_duration(value: &str, id: OperatorId) -> Result<IsoDuration, ExprError> {
    if value.is_empty() || value.len() > MAX_DURATION_TEXT_BYTES {
        return Err(invalid(
            id,
            "duration",
            "is invalid or exceeds the duration limit",
        ));
    }
    let bytes = value.as_bytes();
    let mut cursor = 0;
    let sign: i64 = match bytes.first() {
        Some(b'-') => {
            cursor += 1;
            -1
        }
        Some(b'+') => {
            cursor += 1;
            1
        }
        _ => 1,
    };
    if bytes.get(cursor) != Some(&b'P') {
        return Err(invalid(
            id,
            "duration",
            "must use the supported ISO 8601 duration form",
        ));
    }
    cursor += 1;
    let mut in_time = false;
    let mut seen = [false; 7];
    let mut rank = 0_u8;
    let mut any = false;
    let mut years = 0_i64;
    let mut months = 0_i64;
    let mut days = 0_i64;
    let mut weeks = 0_i64;
    let mut hours = 0_i64;
    let mut minutes = 0_i64;
    let mut seconds = 0_i64;
    let mut nanos = 0_i64;
    while cursor < bytes.len() {
        if bytes[cursor] == b'T' {
            if in_time {
                return Err(invalid(
                    id,
                    "duration",
                    "contains more than one time separator",
                ));
            }
            in_time = true;
            cursor += 1;
            continue;
        }
        let number_start = cursor;
        let mut whole = 0_i64;
        while cursor < bytes.len() && bytes[cursor].is_ascii_digit() {
            whole = whole
                .checked_mul(10)
                .and_then(|value| value.checked_add(i64::from(bytes[cursor] - b'0')))
                .ok_or_else(|| {
                    invalid(id, "duration", "component is outside the supported range")
                })?;
            cursor += 1;
        }
        if cursor == number_start {
            return Err(invalid(id, "duration", "contains an invalid component"));
        }
        let mut fraction = 0_i64;
        let mut fraction_digits = 0_u8;
        if bytes.get(cursor) == Some(&b'.') {
            cursor += 1;
            let fraction_start = cursor;
            while cursor < bytes.len() && bytes[cursor].is_ascii_digit() {
                if fraction_digits == 9 {
                    return Err(invalid(
                        id,
                        "duration",
                        "fractional seconds exceed nanosecond precision",
                    ));
                }
                fraction = fraction * 10 + i64::from(bytes[cursor] - b'0');
                fraction_digits += 1;
                cursor += 1;
            }
            if cursor == fraction_start {
                return Err(invalid(id, "duration", "fractional seconds require digits"));
            }
            for _ in fraction_digits..9 {
                fraction *= 10;
            }
        }
        let unit = *bytes
            .get(cursor)
            .ok_or_else(|| invalid(id, "duration", "ends before a component unit"))?;
        cursor += 1;
        let (component_rank, slot) = match (in_time, unit) {
            (false, b'Y') => (0, 0),
            (false, b'M') => (1, 1),
            (false, b'D') => (2, 2),
            (false, b'W') => (2, 6),
            (true, b'H') => (3, 3),
            (true, b'M') => (4, 4),
            (true, b'S') => (5, 5),
            _ => return Err(invalid(id, "duration", "uses an unsupported ISO 8601 unit")),
        };
        if component_rank < rank || seen[slot] || (fraction_digits > 0 && slot != 5) {
            return Err(invalid(
                id,
                "duration",
                "components must be unique and ordered",
            ));
        }
        seen[slot] = true;
        rank = component_rank + 1;
        any = true;
        match slot {
            0 => years = whole,
            1 => months = whole,
            2 => days = whole,
            3 => hours = whole,
            4 => minutes = whole,
            5 => {
                seconds = whole;
                nanos = fraction;
            }
            6 => weeks = whole,
            _ => unreachable!(),
        }
    }
    if !any || (in_time && !seen[3..].iter().any(|seen| *seen)) {
        return Err(invalid(
            id,
            "duration",
            "must contain at least one component",
        ));
    }
    if seen[6] && (seen[0..3].iter().any(|seen| *seen) || in_time) {
        return Err(invalid(
            id,
            "duration",
            "week durations cannot be combined with other components",
        ));
    }
    let calendar_months = years
        .checked_mul(12)
        .and_then(|value| value.checked_add(months))
        .and_then(|value| value.checked_mul(sign))
        .ok_or_else(|| {
            invalid(
                id,
                "duration",
                "calendar month amount is outside the supported range",
            )
        })?;
    let calendar_days = weeks
        .checked_mul(7)
        .and_then(|week_days| week_days.checked_add(days))
        .and_then(|value| value.checked_mul(sign))
        .ok_or_else(|| {
            invalid(
                id,
                "duration",
                "calendar day amount is outside the supported range",
            )
        })?;
    let elapsed_seconds = hours
        .checked_mul(3_600)
        .and_then(|value| value.checked_add(minutes.checked_mul(60)?))
        .and_then(|value| value.checked_add(seconds))
        .and_then(|value| value.checked_mul(sign))
        .ok_or_else(|| {
            invalid(
                id,
                "duration",
                "elapsed amount is outside the supported range",
            )
        })?;
    let elapsed_nanos = nanos.checked_mul(sign).ok_or_else(|| {
        invalid(
            id,
            "duration",
            "fractional amount is outside the supported range",
        )
    })?;
    Ok(IsoDuration {
        calendar_months,
        calendar_days,
        elapsed_seconds,
        elapsed_nanos,
    })
}

fn time_truncate(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let instant = parse_instant(text(fields, id, "value")?, id, "value")?;
    let zone = field_zone(fields, id)?;
    let local = instant.with_timezone(&zone);
    validate_year(local.year(), id, "value")?;
    let local = local.naive_local();
    let unit = text(fields, id, "unit")?;
    let date = local.date();
    let time = local.time();
    let truncated = match unit {
        "second" => date.and_time(
            time.with_nanosecond(0)
                .ok_or_else(|| invalid(id, "unit", "is invalid"))?,
        ),
        "minute" => date.and_time(
            NaiveTime::from_hms_opt(time.hour(), time.minute(), 0)
                .ok_or_else(|| invalid(id, "unit", "is invalid"))?,
        ),
        "hour" => date.and_time(
            NaiveTime::from_hms_opt(time.hour(), 0, 0)
                .ok_or_else(|| invalid(id, "unit", "is invalid"))?,
        ),
        "day" => date.and_time(NaiveTime::MIN),
        "week" => date
            .checked_sub_signed(Duration::days(i64::from(
                date.weekday().num_days_from_monday(),
            )))
            .ok_or_else(|| invalid(id, "value", "calendar truncation overflow"))?
            .and_time(NaiveTime::MIN),
        "month" => date
            .with_day(1)
            .ok_or_else(|| invalid(id, "value", "calendar truncation overflow"))?
            .and_time(NaiveTime::MIN),
        "quarter" => {
            let month = ((date.month0() / 3) * 3) + 1;
            NaiveDate::from_ymd_opt(date.year(), month, 1)
                .ok_or_else(|| invalid(id, "value", "calendar truncation overflow"))?
                .and_time(NaiveTime::MIN)
        }
        "year" => NaiveDate::from_ymd_opt(date.year(), 1, 1)
            .ok_or_else(|| invalid(id, "value", "calendar truncation overflow"))?
            .and_time(NaiveTime::MIN),
        _ => {
            return Err(invalid(
                id,
                "unit",
                "must be second, minute, hour, day, week, month, quarter, or year",
            ));
        }
    };
    let result = localize(zone, truncated, id, "value")?.with_timezone(&Utc);
    validate_year(result.year(), id, "value")?;
    Ok(output_text(format_utc(result)))
}

fn to_zone(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let instant = parse_instant(text(fields, id, "value")?, id, "value")?;
    let zone = parse_zone(text(fields, id, "zone")?)
        .map_err(|_| invalid(id, "zone", "must name a known IANA time zone"))?;
    let local = instant.with_timezone(&zone);
    validate_year(local.year(), id, "value")?;
    Ok(output_text(
        local.to_rfc3339_opts(SecondsFormat::AutoSi, true),
    ))
}

fn epoch_to_time(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let value = integer_field(fields, id, "value")?;
    let unit = optional_text(fields, id, "unit")?.unwrap_or("seconds");
    let (seconds, nanos) = match unit {
        "seconds" => (value, 0),
        "milliseconds" => (
            value.div_euclid(1_000),
            value.rem_euclid(1_000) as u32 * 1_000_000,
        ),
        _ => return Err(invalid(id, "unit", "must be seconds or milliseconds")),
    };
    let instant = DateTime::<Utc>::from_timestamp(seconds, nanos)
        .ok_or_else(|| invalid(id, "value", "is outside the supported instant range"))?;
    validate_year(instant.year(), id, "value")?;
    Ok(output_text(format_utc(instant)))
}

fn time_to_epoch(fields: &Map<String, Value>, id: OperatorId) -> Result<Value, ExprError> {
    let instant = parse_instant(text(fields, id, "value")?, id, "value")?;
    let unit = optional_text(fields, id, "unit")?.unwrap_or("seconds");
    let divisor = match unit {
        "seconds" => 1_000_000_000_i128,
        "milliseconds" => 1_000_000,
        _ => return Err(invalid(id, "unit", "must be seconds or milliseconds")),
    };
    let value = i64::try_from(epoch_nanoseconds(instant) / divisor)
        .map_err(|_| invalid(id, "value", "is outside the epoch result range"))?;
    Ok(Value::Number(Number::from(value)))
}

fn add_business_days(
    fields: &Map<String, Value>,
    id: OperatorId,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    let start = parse_date(required(fields, id, "value")?, id)?;
    let days = integer_field(fields, id, "days")?;
    let mut holidays = Vec::new();
    if let Some(value) = fields.get("holidays") {
        let dates = value
            .as_array()
            .ok_or_else(|| invalid(id, "holidays", "must be an array of dates"))?;
        if dates.len() > MAX_HOLIDAY_DATES {
            return Err(invalid(id, "holidays", "exceeds the 10,000 date limit"));
        }
        budget.charge_steps(dates.len())?;
        holidays.reserve(dates.len());
        for value in dates {
            holidays.push(i64::from(parse_date(value, id)?.num_days_from_ce()));
        }
        holidays.sort_unstable();
        holidays.dedup();
        holidays.retain(|ordinal| {
            NaiveDate::from_num_days_from_ce_opt(*ordinal as i32)
                .is_some_and(|date| !matches!(date.weekday(), Weekday::Sat | Weekday::Sun))
        });
    }
    if days == 0 {
        return Ok(output_text(format_date(start)?));
    }
    let distance = days.unsigned_abs();
    let min_ordinal = i64::from(
        NaiveDate::from_ymd_opt(MIN_SUPPORTED_YEAR, 1, 1)
            .ok_or_else(|| ExprError::msg("supported date bound is invalid"))?
            .num_days_from_ce(),
    );
    let max_ordinal = i64::from(
        NaiveDate::from_ymd_opt(MAX_SUPPORTED_YEAR, 12, 31)
            .ok_or_else(|| ExprError::msg("supported date bound is invalid"))?
            .num_days_from_ce(),
    );
    let start_ordinal = i64::from(start.num_days_from_ce());
    let max_distance = if days.is_negative() {
        start_ordinal - min_ordinal
    } else {
        max_ordinal - start_ordinal
    };
    if i128::from(distance) > i128::from(max_distance) {
        return Err(invalid(
            id,
            "days",
            "business day result is outside the supported date range",
        ));
    }
    let mut low = distance;
    let mut high = u64::try_from(max_distance).unwrap_or(u64::MAX);
    while low < high {
        budget.charge_steps(1)?;
        let middle = low + (high - low) / 2;
        let candidate = shift_date(start, middle, days.is_negative()).ok_or_else(|| {
            invalid(
                id,
                "days",
                "business day result is outside the supported date range",
            )
        })?;
        let count = business_days_between(start, candidate, days.is_negative(), &holidays);
        if count >= i128::from(distance) {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    let result = shift_date(start, low, days.is_negative()).ok_or_else(|| {
        invalid(
            id,
            "days",
            "business day result is outside the supported date range",
        )
    })?;
    Ok(output_text(format_date(result)?))
}

fn shift_date(date: NaiveDate, distance: u64, backwards: bool) -> Option<NaiveDate> {
    if backwards {
        date.checked_sub_days(Days::new(distance))
    } else {
        date.checked_add_days(Days::new(distance))
    }
}

fn shift_days(date: NaiveDate, days: i64) -> Option<NaiveDate> {
    if days < 0 {
        date.checked_sub_days(Days::new(days.unsigned_abs()))
    } else {
        date.checked_add_days(Days::new(days as u64))
    }
}

fn business_days_between(
    start: NaiveDate,
    end: NaiveDate,
    backwards: bool,
    holidays: &[i64],
) -> i128 {
    let start_ordinal = i64::from(start.num_days_from_ce());
    let end_ordinal = i64::from(end.num_days_from_ce());
    let (first, after_last) = if backwards {
        (end_ordinal, start_ordinal)
    } else {
        (start_ordinal + 1, end_ordinal + 1)
    };
    let weekdays = weekday_count(first, after_last);
    let holiday_start = holidays.partition_point(|holiday| *holiday < first);
    let holiday_end = holidays.partition_point(|holiday| *holiday < after_last);
    weekdays - i128::try_from(holiday_end - holiday_start).unwrap_or(i128::MAX)
}

fn weekday_count(first: i64, after_last: i64) -> i128 {
    if after_last <= first {
        return 0;
    }
    let length = after_last - first;
    let weeks = length / 7;
    let remainder = (length % 7) as u32;
    let date = match NaiveDate::from_num_days_from_ce_opt(first as i32) {
        Some(date) => date,
        None => return 0,
    };
    let mut result = i128::from(weeks) * 5;
    for offset in 0..remainder {
        let weekday = (date.weekday().num_days_from_monday() + offset) % 7;
        if weekday < 5 {
            result += 1;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::{
        IANA_TZDB_VERSION, OperatorId, TIME_ZONE_DATABASE_VERSION, parse_duration, pattern,
    };

    #[test]
    fn time_zone_database_version_is_pinned_and_exposed() {
        assert_eq!(TIME_ZONE_DATABASE_VERSION, "2025b");
        assert_eq!(TIME_ZONE_DATABASE_VERSION, IANA_TZDB_VERSION);
    }

    #[test]
    fn date_time_patterns_cover_offsets_and_fractional_seconds() {
        assert_eq!(
            pattern("YYYY-MM-DDTHH:mm:ssZ"),
            Some(("%Y-%m-%dT%H:%M:%S%:z", true))
        );
        assert_eq!(
            pattern("YYYY-MM-DDTHH:mm:ss.SSSSSSSSS"),
            Some(("%Y-%m-%dT%H:%M:%S%.9f", false))
        );
        assert_eq!(pattern("YYYY-M-D"), None);
    }

    #[test]
    fn iso_duration_parser_rejects_unbounded_and_out_of_order_forms() {
        assert!(parse_duration("P1Y2M3DT4H5M6.7S", OperatorId::TimeAdd).is_ok());
        assert!(parse_duration("P1DT2H", OperatorId::TimeAdd).is_ok());
        assert!(parse_duration("P1W", OperatorId::TimeAdd).is_ok());
        assert!(parse_duration("P1D1Y", OperatorId::TimeAdd).is_err());
        assert!(parse_duration("P1W2D", OperatorId::TimeAdd).is_err());
        assert!(parse_duration("PT1.1234567890S", OperatorId::TimeAdd).is_err());
    }
}
