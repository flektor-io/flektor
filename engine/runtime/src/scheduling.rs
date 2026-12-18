#[cfg(feature = "schedules-tz")]
use chrono::NaiveDateTime;
use chrono::{DateTime, Datelike, Duration, FixedOffset, NaiveDate, TimeZone, Timelike, Utc};
#[cfg(feature = "schedules-tz")]
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};

const CRON_HORIZON_DAYS: i64 = 146_097;

pub fn next_after(expression: &str, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let offset = FixedOffset::east_opt(0)?;
    next_after_with_offset(expression, after.with_timezone(&offset))
        .map(|value| value.with_timezone(&Utc))
}

pub fn next_after_with_offset(
    expression: &str,
    after: DateTime<FixedOffset>,
) -> Option<DateTime<FixedOffset>> {
    CronExpression::parse(expression)?.next_after_with_offset(after)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CronExpression {
    minute: CronField,
    hour: CronField,
    day_of_month: CronField,
    month: CronField,
    day_of_week: CronField,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CronField {
    min: u32,
    max: u32,
    allowed: u64,
}

impl CronField {
    fn parse(raw: &str, min: u32, max: u32) -> Option<Self> {
        let mut field = Self {
            min,
            max,
            allowed: 0,
        };
        for raw_part in raw.split(',') {
            Self::parse_part(raw_part, min, max, &mut field)?;
        }
        (field.allowed != 0).then_some(field)
    }

    fn parse_part(raw_part: &str, min: u32, max: u32, field: &mut Self) -> Option<()> {
        let part = raw_part.trim();
        if part.is_empty() {
            return None;
        }
        let (range, step) = part.split_once('/').map_or((part, 1), |(range, raw_step)| {
            (range, raw_step.parse::<u32>().unwrap_or_default())
        });
        if step == 0 {
            return None;
        }
        let (start, end) = if range == "*" {
            (min, max)
        } else if let Some((start, end)) = range.split_once('-') {
            (start.parse().ok()?, end.parse().ok()?)
        } else {
            let value = range.parse().ok()?;
            (value, value)
        };
        if start < min || end > max || start > end {
            return None;
        }
        let mut value = start;
        loop {
            field.allowed |= 1u64 << (value - min);
            if value.saturating_add(step) > end {
                break;
            }
            value += step;
        }
        Some(())
    }

    fn contains(&self, value: u32) -> bool {
        value >= self.min && value <= self.max && self.allowed & (1u64 << (value - self.min)) != 0
    }
}

impl CronExpression {
    pub fn parse(expression: &str) -> Option<Self> {
        let normalized = match expression.trim() {
            "@hourly" => "0 * * * *",
            "@daily" => "0 0 * * *",
            "@weekly" => "0 0 * * 0",
            "@monthly" => "0 0 1 * *",
            other => other,
        };
        let fields: Vec<_> = normalized.split_whitespace().collect();
        if fields.len() != 5 {
            return None;
        }
        Some(Self {
            minute: CronField::parse(fields[0], 0, 59)?,
            hour: CronField::parse(fields[1], 0, 23)?,
            day_of_month: CronField::parse(fields[2], 1, 31)?,
            month: CronField::parse(fields[3], 1, 12)?,
            day_of_week: CronField::parse(fields[4], 0, 6)?,
        })
    }

    pub fn next_after(&self, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let offset = FixedOffset::east_opt(0)?;
        self.next_after_with_offset(after.with_timezone(&offset))
            .map(|value| value.with_timezone(&Utc))
    }

    pub fn previous_before(&self, before: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let offset = FixedOffset::east_opt(0)?;
        let before = before.with_timezone(&offset);
        let truncated = before.with_second(0)?.with_nanosecond(0)?;
        let first = if before == truncated {
            truncated - Duration::minutes(1)
        } else {
            truncated
        };
        let low = before - Duration::days(CRON_HORIZON_DAYS);
        let mut date = first.date_naive();

        loop {
            let matching_date = self.previous_matching_date(date, low.date_naive())?;
            if let Some(candidate) = self.previous_instant(first, matching_date, before)
                && candidate >= low
                && candidate < before
            {
                return Some(candidate.with_timezone(&Utc));
            }
            date = matching_date.pred_opt()?;
        }
    }

    pub fn next_after_with_offset(
        &self,
        after: DateTime<FixedOffset>,
    ) -> Option<DateTime<FixedOffset>> {
        let first = after.with_second(0)?.with_nanosecond(0)? + Duration::minutes(1);
        let mut date = first.date_naive();

        loop {
            let matching_date = self.next_matching_date(date)?;
            if let Some(candidate) = self.next_instant(first, matching_date, after) {
                return Some(candidate);
            }
            date = matching_date.succ_opt()?;
        }
    }

    #[cfg(feature = "schedules-tz")]
    pub fn next_after_in_timezone(
        &self,
        after: DateTime<Utc>,
        timezone: Tz,
    ) -> Option<DateTime<Utc>> {
        let after_local = after.with_timezone(&timezone).naive_local();
        let truncated = after_local.with_second(0)?.with_nanosecond(0)?;
        if self.matches_local(truncated) {
            for candidate in local_to_utc_candidates(timezone, truncated) {
                if candidate > after {
                    return Some(candidate);
                }
            }
        }
        let first = truncated + Duration::minutes(1);
        let mut date = first.date();
        loop {
            let matching_date = self.next_matching_date(date)?;
            if let Some(candidate) =
                self.next_instant_in_timezone(first, matching_date, after, timezone)
            {
                return Some(candidate);
            }
            date = matching_date.succ_opt()?;
        }
    }

    pub fn matches_local(&self, date: chrono::NaiveDateTime) -> bool {
        self.matches_day(date.date())
            && self.hour.contains(date.hour())
            && self.minute.contains(date.minute())
    }

    fn matches_day(&self, date: chrono::NaiveDate) -> bool {
        self.month.contains(date.month())
            && self.day_of_month.contains(date.day())
            && self
                .day_of_week
                .contains(date.weekday().num_days_from_sunday())
    }

    fn next_matching_date(&self, start: NaiveDate) -> Option<NaiveDate> {
        let horizon_end = start.checked_add_signed(Duration::days(CRON_HORIZON_DAYS - 1))?;
        let mut year = start.year();
        let mut month = start.month();

        loop {
            let first_of_month = NaiveDate::from_ymd_opt(year, month, 1)?;
            if first_of_month > horizon_end {
                return None;
            }
            if self.month.contains(month) {
                let lower_day = if year == start.year() && month == start.month() {
                    start.day()
                } else {
                    1
                };
                let last_day = last_day_of_month(year, month)?;
                let mut day = next_allowed(&self.day_of_month, lower_day);
                while let Some(candidate_day) = day {
                    if candidate_day > last_day {
                        break;
                    }
                    let candidate = NaiveDate::from_ymd_opt(year, month, candidate_day)?;
                    if candidate > horizon_end {
                        break;
                    }
                    if self
                        .day_of_week
                        .contains(candidate.weekday().num_days_from_sunday())
                    {
                        return Some(candidate);
                    }
                    day = next_allowed(&self.day_of_month, candidate_day + 1);
                }
            }
            if month == 12 {
                year = year.checked_add(1)?;
                month = 1;
            } else {
                month += 1;
            }
        }
    }

    fn previous_matching_date(
        &self,
        start: NaiveDate,
        lower_bound: NaiveDate,
    ) -> Option<NaiveDate> {
        let mut year = start.year();
        let mut month = start.month();

        loop {
            let last_day = last_day_of_month(year, month)?;
            let last_of_month = NaiveDate::from_ymd_opt(year, month, last_day)?;
            if last_of_month < lower_bound {
                return None;
            }
            if self.month.contains(month) {
                let upper_day = if year == start.year() && month == start.month() {
                    start.day()
                } else {
                    last_day
                };
                let mut day = previous_allowed(&self.day_of_month, upper_day);
                while let Some(candidate_day) = day {
                    if candidate_day > last_day {
                        day = previous_allowed(&self.day_of_month, candidate_day - 1);
                        continue;
                    }
                    let candidate = NaiveDate::from_ymd_opt(year, month, candidate_day)?;
                    if candidate < lower_bound {
                        break;
                    }
                    if self
                        .day_of_week
                        .contains(candidate.weekday().num_days_from_sunday())
                    {
                        return Some(candidate);
                    }
                    day = previous_allowed(&self.day_of_month, candidate_day - 1);
                }
            }
            if month == 1 {
                year = year.checked_sub(1)?;
                month = 12;
            } else {
                month -= 1;
            }
        }
    }

    fn next_instant(
        &self,
        first: DateTime<FixedOffset>,
        date: chrono::NaiveDate,
        after: DateTime<FixedOffset>,
    ) -> Option<DateTime<FixedOffset>> {
        let first_hour = if date == first.date_naive() {
            first.hour()
        } else {
            0
        };
        let mut hour = next_allowed(&self.hour, first_hour);
        while let Some(candidate_hour) = hour {
            let first_minute = if date == first.date_naive() && candidate_hour == first.hour() {
                first.minute()
            } else {
                0
            };
            let Some(candidate_minute) = next_allowed(&self.minute, first_minute) else {
                hour = next_allowed(&self.hour, candidate_hour + 1);
                continue;
            };
            let naive = date.and_hms_opt(candidate_hour, candidate_minute, 0)?;
            let candidate = after.offset().from_local_datetime(&naive).single()?;
            if candidate > after {
                return Some(candidate);
            }
            hour = next_allowed(&self.hour, candidate_hour + 1);
        }
        None
    }

    #[cfg(feature = "schedules-tz")]
    fn next_instant_in_timezone(
        &self,
        first: NaiveDateTime,
        date: NaiveDate,
        after: DateTime<Utc>,
        timezone: Tz,
    ) -> Option<DateTime<Utc>> {
        let first_hour = if date == first.date() {
            first.hour()
        } else {
            0
        };
        let mut hour = next_allowed(&self.hour, first_hour);
        while let Some(candidate_hour) = hour {
            let first_minute = if date == first.date() && candidate_hour == first.hour() {
                first.minute()
            } else {
                0
            };
            let Some(candidate_minute) = next_allowed(&self.minute, first_minute) else {
                hour = next_allowed(&self.hour, candidate_hour + 1);
                continue;
            };
            let naive = date.and_hms_opt(candidate_hour, candidate_minute, 0)?;
            for candidate in local_to_utc_candidates(timezone, naive) {
                if candidate > after {
                    return Some(candidate);
                }
            }
            hour = next_allowed(&self.hour, candidate_hour + 1);
        }
        None
    }

    fn previous_instant(
        &self,
        first: DateTime<FixedOffset>,
        date: NaiveDate,
        before: DateTime<FixedOffset>,
    ) -> Option<DateTime<FixedOffset>> {
        let first_hour = if date == first.date_naive() {
            first.hour()
        } else {
            23
        };
        let mut hour = previous_allowed(&self.hour, first_hour);
        while let Some(candidate_hour) = hour {
            let first_minute = if date == first.date_naive() && candidate_hour == first.hour() {
                first.minute()
            } else {
                59
            };
            let Some(candidate_minute) = previous_allowed(&self.minute, first_minute) else {
                hour = previous_allowed(&self.hour, candidate_hour.saturating_sub(1));
                continue;
            };
            let naive = date.and_hms_opt(candidate_hour, candidate_minute, 0)?;
            let candidate = before.offset().from_local_datetime(&naive).single()?;
            if candidate < before {
                return Some(candidate);
            }
            hour = previous_allowed(&self.hour, candidate_hour.saturating_sub(1));
        }
        None
    }
}

fn next_allowed(field: &CronField, lower_bound: u32) -> Option<u32> {
    (lower_bound..=field.max).find(|value| field.contains(*value))
}

fn previous_allowed(field: &CronField, upper_bound: u32) -> Option<u32> {
    (field.min..=upper_bound)
        .rev()
        .find(|value| field.contains(*value))
}

fn last_day_of_month(year: i32, month: u32) -> Option<u32> {
    (28..=31)
        .rev()
        .find(|day| NaiveDate::from_ymd_opt(year, month, *day).is_some())
}

#[cfg(feature = "schedules-tz")]
fn local_to_utc_candidates(timezone: Tz, naive: NaiveDateTime) -> Vec<DateTime<Utc>> {
    match timezone.from_local_datetime(&naive) {
        chrono::LocalResult::Single(value) => vec![value.with_timezone(&Utc)],
        chrono::LocalResult::Ambiguous(first, second) => {
            let mut values = vec![first.with_timezone(&Utc), second.with_timezone(&Utc)];
            values.sort_unstable();
            values
        }
        chrono::LocalResult::None => Vec::new(),
    }
}

pub fn validate_expression(expression: &str) -> bool {
    CronExpression::parse(expression).is_some()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScheduleStatus {
    Active,
    Paused,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleState {
    pub status: ScheduleStatus,
    pub next_run_at: DateTime<Utc>,
    #[serde(default)]
    pub last_run_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub last_execution_id: String,
    #[serde(default)]
    pub claimed_by: String,
    #[serde(default)]
    pub claim_expires_at: Option<DateTime<Utc>>,
}

impl ScheduleState {
    pub fn new(next_run_at: DateTime<Utc>) -> Self {
        Self {
            status: ScheduleStatus::Active,
            next_run_at,
            last_run_at: None,
            last_execution_id: String::new(),
            claimed_by: String::new(),
            claim_expires_at: None,
        }
    }

    pub fn pause(&mut self) {
        self.status = ScheduleStatus::Paused;
        self.release_claim();
    }

    pub fn resume(&mut self, next_run_at: DateTime<Utc>) {
        self.status = ScheduleStatus::Active;
        self.next_run_at = next_run_at;
        self.release_claim();
    }

    pub fn mark_triggered(
        &mut self,
        execution_id: impl Into<String>,
        at: DateTime<Utc>,
        next_run_at: DateTime<Utc>,
    ) {
        self.last_execution_id = execution_id.into();
        self.last_run_at = Some(at);
        self.next_run_at = next_run_at;
        self.release_claim();
    }

    pub fn claim(&mut self, claimed_by: impl Into<String>, expires_at: DateTime<Utc>) {
        self.claimed_by = claimed_by.into();
        self.claim_expires_at = Some(expires_at);
    }

    pub fn release_claim(&mut self) {
        self.claimed_by = String::new();
        self.claim_expires_at = None;
    }

    pub fn is_claim_expired(&self, now: DateTime<Utc>) -> bool {
        match self.claim_expires_at {
            Some(expires_at) => now >= expires_at,
            None => self.claimed_by.is_empty(),
        }
    }

    pub fn is_due(&self, now: DateTime<Utc>) -> bool {
        self.status == ScheduleStatus::Active
            && self.next_run_at <= now
            && (self.claimed_by.is_empty() || self.is_claim_expired(now))
    }
}

#[cfg(test)]
mod tests {
    use crate::scheduling::{
        CronExpression, DateTime, Duration, FixedOffset, ScheduleState, ScheduleStatus, Timelike,
        Utc, next_after, next_after_with_offset, validate_expression,
    };
    use chrono::TimeZone;
    #[cfg(feature = "schedules-tz")]
    use chrono_tz::Tz;

    fn at(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, mi, 0).unwrap()
    }

    fn brute_next(expression: &CronExpression, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let mut candidate = after + Duration::minutes(1);
        candidate = candidate.with_second(0)?.with_nanosecond(0)?;
        for _ in 0..(366 * 24 * 60) {
            if expression.matches_local(candidate.naive_utc()) {
                return Some(candidate);
            }
            candidate += Duration::minutes(1);
        }
        None
    }

    fn brute_previous(expression: &CronExpression, before: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let truncated = before.with_second(0)?.with_nanosecond(0)?;
        let mut candidate = if before == truncated {
            truncated - Duration::minutes(1)
        } else {
            truncated
        };
        for _ in 0..(366 * 24 * 60) {
            if expression.matches_local(candidate.naive_utc()) && candidate < before {
                return Some(candidate);
            }
            candidate -= Duration::minutes(1);
        }
        None
    }

    #[test]
    fn cron_five_fields_table() {
        let cases = [
            (
                "*/15 * * * *",
                at(2026, 7, 30, 10, 7),
                at(2026, 7, 30, 10, 15),
            ),
            ("0 9 * * *", at(2026, 7, 30, 10, 0), at(2026, 7, 31, 9, 0)),
            ("30 8 1 * *", at(2026, 7, 30, 0, 0), at(2026, 8, 1, 8, 30)),
            ("0 12 * * 0", at(2026, 7, 30, 0, 0), at(2026, 8, 2, 12, 0)),
            ("0 0 * 2 *", at(2026, 7, 30, 0, 0), at(2027, 2, 1, 0, 0)),
        ];
        for (expression, from, expected) in cases {
            assert_eq!(
                next_after(expression, from),
                Some(expected),
                "{expression} desde {from}"
            );
        }
    }

    #[test]
    fn field_walker_matches_the_bruteforce_calendar_oracle() {
        // Arrange
        let cases = [
            ("0 0 31 * *", at(2026, 4, 1, 0, 0), at(2026, 4, 1, 0, 0)),
            ("0 0 29 2 *", at(2023, 3, 1, 0, 0), at(2024, 3, 1, 0, 0)),
            ("0 0 1 * 0", at(2026, 1, 1, 0, 0), at(2026, 1, 1, 0, 0)),
        ];

        // Act
        let results = cases.map(|(expression, next_from, previous_from)| {
            let cron = CronExpression::parse(expression).unwrap();
            (
                cron.next_after(next_from),
                brute_next(&cron, next_from),
                cron.previous_before(previous_from),
                brute_previous(&cron, previous_from),
            )
        });

        // Assert
        for ((next, expected_next, previous, expected_previous), (expression, _, _)) in
            results.into_iter().zip(cases)
        {
            assert_eq!(next, expected_next, "next {expression}");
            assert_eq!(previous, expected_previous, "previous {expression}");
        }
    }

    #[test]
    fn calendar_edges_keep_leap_and_non_leap_month_semantics() {
        // Arrange
        let leap = CronExpression::parse("0 0 29 2 *").unwrap();
        let month_end = CronExpression::parse("0 0 31 * *").unwrap();

        // Act
        let leap_next = leap.next_after(at(2024, 2, 28, 23, 59));
        let non_leap_next = leap.next_after(at(2023, 2, 28, 23, 59));
        let month_end_next = month_end.next_after(at(2026, 4, 1, 0, 0));

        // Assert
        assert_eq!(leap_next, Some(at(2024, 2, 29, 0, 0)));
        assert_eq!(non_leap_next, Some(at(2024, 2, 29, 0, 0)));
        assert_eq!(month_end_next, Some(at(2026, 5, 31, 0, 0)));
    }

    #[test]
    fn cron_rejects_malformed_expressions() {
        for expression in ["", "* * *", "61 * * * *", "not a cron"] {
            assert!(!validate_expression(expression), "{expression}");
        }
        assert!(validate_expression("@daily"));
        assert!(validate_expression("*/5 * * * *"));
    }

    #[test]
    fn previous_occurrence_uses_the_same_cron_kernel() {
        let expression = CronExpression::parse("0 8 * * *").unwrap();
        assert_eq!(
            expression.previous_before(at(2026, 8, 3, 8, 0)),
            Some(at(2026, 8, 2, 8, 0))
        );
        let leap_day = CronExpression::parse("0 0 29 2 *").unwrap();
        assert_eq!(
            leap_day.previous_before(at(2024, 2, 29, 0, 0)),
            Some(at(2020, 2, 29, 0, 0))
        );
    }

    #[test]
    fn offset_variant_preserves_local_wall_time() {
        let offset = FixedOffset::west_opt(3 * 3600).unwrap();
        let from = offset.with_ymd_and_hms(2026, 7, 30, 1, 30, 0).unwrap();
        let next = next_after_with_offset("0 2 * * *", from).unwrap();
        assert_eq!(next.hour(), 2);
        assert_eq!(next.offset().local_minus_utc(), -3 * 3600);
    }

    #[test]
    #[cfg(feature = "schedules-tz")]
    fn timezone_aware_next_matches_minute_scan_oracle() {
        fn minute_scan(
            expression: &CronExpression,
            after: DateTime<Utc>,
            timezone: Tz,
        ) -> Option<DateTime<Utc>> {
            let mut candidate = after + chrono::Duration::minutes(1);
            candidate = candidate.with_second(0)?.with_nanosecond(0)?;
            for _ in 0..(366 * 24 * 60) {
                let local = candidate.with_timezone(&timezone).naive_local();
                if expression.matches_local(local) {
                    return Some(candidate);
                }
                candidate += chrono::Duration::minutes(1);
            }
            None
        }

        let timezone = Tz::America__New_York;
        let cases = [
            ("*/15 * * * *", at(2026, 3, 8, 6, 7)),
            ("0 9 * * *", at(2026, 3, 8, 10, 0)),
            ("0 0 1 1 *", at(2026, 7, 30, 0, 0)),
            ("30 8 1 * *", at(2026, 11, 1, 0, 0)),
            ("0 12 * * 0", at(2026, 7, 30, 0, 0)),
            ("30 1 * * *", at(2026, 11, 1, 5, 30)),
        ];
        for (expression, from) in cases {
            let cron = CronExpression::parse(expression).unwrap();
            let fast = cron.next_after_in_timezone(from, timezone);
            let slow = minute_scan(&cron, from, timezone);
            assert_eq!(fast, slow, "{expression} from {from}");
        }
    }

    #[test]
    #[cfg(feature = "schedules-tz")]
    fn timezone_aware_next_is_faster_than_minute_scan_for_sparse_cron() {
        use std::time::Instant;

        let cron = CronExpression::parse("0 0 1 1 *").unwrap();
        let from = at(2026, 7, 30, 0, 0);
        let timezone = Tz::UTC;

        let started = Instant::now();
        let fast = cron.next_after_in_timezone(from, timezone);
        let fast_elapsed = started.elapsed();

        let started = Instant::now();
        let mut candidate = from + chrono::Duration::minutes(1);
        candidate = candidate
            .with_second(0)
            .unwrap()
            .with_nanosecond(0)
            .unwrap();
        let mut slow = None;
        for _ in 0..(366 * 24 * 60 * 4) {
            let local = candidate.with_timezone(&timezone).naive_local();
            if cron.matches_local(local) {
                slow = Some(candidate);
                break;
            }
            candidate += chrono::Duration::minutes(1);
        }
        let slow_elapsed = started.elapsed();

        assert_eq!(fast, slow);
        assert!(
            fast_elapsed * 10 < slow_elapsed || fast_elapsed.as_micros() < 5_000,
            "field advance {fast_elapsed:?} should beat minute scan {slow_elapsed:?}"
        );
    }

    #[test]
    fn schedule_lifecycle() {
        let start = at(2026, 7, 30, 9, 0);
        let mut schedule = ScheduleState::new(start);
        assert!(schedule.is_due(start));
        assert!(!schedule.is_due(at(2026, 7, 30, 8, 59)));

        schedule.claim("dispatcher-1", at(2026, 7, 30, 9, 5));
        assert!(
            !schedule.is_due(at(2026, 7, 30, 9, 1)),
            "claim vivo bloquea"
        );
        assert!(
            schedule.is_due(at(2026, 7, 30, 9, 6)),
            "claim vencido libera"
        );

        schedule.mark_triggered("exec-1", at(2026, 7, 30, 9, 0), at(2026, 7, 31, 9, 0));
        assert_eq!(schedule.last_execution_id, "exec-1");
        assert!(schedule.claimed_by.is_empty());
        assert!(!schedule.is_due(at(2026, 7, 30, 10, 0)));

        schedule.pause();
        assert!(
            !schedule.is_due(at(2026, 8, 1, 0, 0)),
            "pausado nunca dispara"
        );
        schedule.resume(at(2026, 8, 1, 9, 0));
        assert_eq!(schedule.status, ScheduleStatus::Active);
        assert!(schedule.is_due(at(2026, 8, 1, 9, 0)));
    }
}
