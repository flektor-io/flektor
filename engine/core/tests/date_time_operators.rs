use chrono::{DateTime, Duration, Months, NaiveDate, SecondsFormat, Utc};
use flektor_core::expressions::{Env, ExprError, ExprPlan};
use proptest::prelude::*;
use serde_json::{Value, json};

fn evaluate(expression: &Value) -> Result<Value, ExprError> {
    let plan = ExprPlan::compile(expression)?;
    plan.evaluate(&Env::empty())
}

#[test]
fn calendar_arithmetic_clamps_and_queries_the_proleptic_gregorian_calendar() {
    assert_eq!(
        evaluate(&json!({"$dateAddMonths":{"value":"2025-01-31","months":1}})).unwrap(),
        json!("2025-02-28")
    );
    assert_eq!(
        evaluate(&json!({"$dateAddYears":{"value":"2024-02-29","years":1}})).unwrap(),
        json!("2025-02-28")
    );
    assert_eq!(
        evaluate(&json!({"$dateDiff":{"from":"2025-01-31","to":"2025-03-01","unit":"months"}}))
            .unwrap(),
        json!(2)
    );
    assert_eq!(
        evaluate(&json!({"$startOfMonth":{"value":"2024-02-29"}})).unwrap(),
        json!("2024-02-01")
    );
    assert_eq!(
        evaluate(&json!({"$endOfMonth":{"value":"2024-02-01"}})).unwrap(),
        json!("2024-02-29")
    );
    assert_eq!(
        evaluate(&json!({"$dayOfWeek":{"value":"2025-01-06"}})).unwrap(),
        json!(1)
    );
    assert_eq!(
        evaluate(&json!({"$isoWeek":{"value":"2021-01-01"}})).unwrap(),
        json!({"weekYear":2020,"week":53})
    );
    assert_eq!(
        evaluate(&json!({"$daysInMonth":{"value":"1900-02-01"}})).unwrap(),
        json!(28)
    );
    assert_eq!(
        evaluate(&json!({"$isLeapYear":{"value":"2000-01-01"}})).unwrap(),
        json!(true)
    );
    assert!(
        evaluate(&json!({
            "$dateAddMonths":{"value":"0000-01-31","months":-1}
        }))
        .is_err()
    );
    assert!(
        evaluate(&json!({
            "$dateAddMonths":{"value":"9999-12-31","months":1}
        }))
        .is_err()
    );
}

#[test]
fn legacy_tagged_dates_keep_their_output_and_accept_string_inputs() {
    assert_eq!(
        evaluate(&json!({"$dateAddDays":{"value":"2025-01-01","days":1}})).unwrap(),
        json!({"__flektor_date":"2025-01-02"})
    );
    assert_eq!(
        evaluate(&json!({"$dateFormat":{"value":"2025-01-02","format":"DD/MM/YYYY"}})).unwrap(),
        json!("02/01/2025")
    );
    assert_eq!(
        evaluate(
            &json!({"$dateCompare":{"left":"2025-01-01","right":{"__flektor_date":"2025-01-02"}}})
        )
        .unwrap(),
        json!(-1)
    );
}

#[test]
fn business_day_arithmetic_skips_weekends_and_listed_holidays_in_both_directions() {
    let forward = json!({
        "$addBusinessDays": {
            "value": "2025-01-03",
            "days": 1,
            "holidays": ["2025-01-06"]
        }
    });
    let backward = json!({
        "$addBusinessDays": {
            "value": "2025-01-07",
            "days": -1,
            "holidays": ["2025-01-06"]
        }
    });
    assert_eq!(evaluate(&forward).unwrap(), json!("2025-01-07"));
    assert_eq!(evaluate(&backward).unwrap(), json!("2025-01-03"));
}

#[test]
fn parsing_formatting_and_zone_conversion_are_pinned_and_normalized() {
    assert_eq!(
        evaluate(&json!({"$timeParse":{"value":"2025-01-02T03:04:05+02:00"}})).unwrap(),
        json!("2025-01-02T01:04:05Z")
    );
    assert_eq!(
        evaluate(&json!({
            "$timeParse": {
                "value":"2025-01-02T03:04:05",
                "format":"YYYY-MM-DDTHH:mm:ss",
                "zone":"America/New_York"
            }
        }))
        .unwrap(),
        json!("2025-01-02T08:04:05Z")
    );
    assert_eq!(
        evaluate(&json!({
            "$timeParse": {
                "value":"2025-01-02",
                "format":"YYYY-MM-DD",
                "zone":"America/New_York"
            }
        }))
        .unwrap(),
        json!("2025-01-02T05:00:00Z")
    );
    assert_eq!(
        evaluate(&json!({
            "$timeFormat": {
                "value":"2025-01-02T03:04:05.125Z",
                "format":"YYYY-MM-DDTHH:mm:ss.SSSZ",
                "zone":"America/New_York"
            }
        }))
        .unwrap(),
        json!("2025-01-01T22:04:05.125-05:00")
    );
    assert_eq!(
        evaluate(&json!({
            "$toZone": {"value":"2025-01-01T00:00:00Z","zone":"America/New_York"}
        }))
        .unwrap(),
        json!("2024-12-31T19:00:00-05:00")
    );
}

#[test]
fn comparisons_differences_bounds_and_calendar_additions_are_deterministic() {
    assert_eq!(
        evaluate(&json!({
            "$timeCompare": {
                "left":"2025-01-01T01:00:00+01:00",
                "right":"2025-01-01T00:00:00Z"
            }
        }))
        .unwrap(),
        json!(0)
    );
    assert_eq!(
        evaluate(&json!({
            "$timeBetween": {
                "value":"2025-01-02T00:00:00Z",
                "start":"2025-01-02T00:00:00Z",
                "end":"2025-01-03T00:00:00Z"
            }
        }))
        .unwrap(),
        json!(true)
    );
    assert_eq!(
        evaluate(&json!({
            "$timeDiff": {
                "from":"2025-01-01T00:00:02.500Z",
                "to":"2025-01-01T00:00:00Z",
                "unit":"seconds"
            }
        }))
        .unwrap(),
        json!(-2)
    );
    assert_eq!(
        evaluate(&json!({"$timeAdd":{"value":"2025-01-31T12:00:00Z","duration":"P1M"}})).unwrap(),
        json!("2025-02-28T12:00:00Z")
    );
    assert_eq!(
        evaluate(&json!({"$timeAdd":{"value":"2025-03-08T17:00:00Z","duration":"P1D","zone":"America/New_York"}})).unwrap(),
        json!("2025-03-09T16:00:00Z")
    );
    assert_eq!(
        evaluate(&json!({"$timeTruncate":{"value":"2025-01-08T16:45:12Z","unit":"week"}})).unwrap(),
        json!("2025-01-06T00:00:00Z")
    );
    assert_eq!(
        evaluate(&json!({"$timeAdd":{"value":"1970-01-01T00:00:00Z","duration":"PT10000000000S"}}))
            .unwrap(),
        json!("2286-11-20T17:46:40Z")
    );
    assert_eq!(
        evaluate(&json!({"$timeAdd":{"value":"2025-01-01T00:00:00Z","duration":"P1W"}})).unwrap(),
        json!("2025-01-08T00:00:00Z")
    );
    assert!(
        evaluate(&json!({
            "$timeAdd":{"value":"2025-01-01T00:00:00Z","duration":"P1W2D"}
        }))
        .is_err()
    );
    assert_eq!(
        evaluate(&json!({"$dateAddDays":{"value":"1970-01-01","days":1000000}})).unwrap(),
        json!({"__flektor_date":"4707-11-29"})
    );
}

#[test]
fn dst_gaps_and_overlaps_are_rejected_without_guessing() {
    let gap = json!({
        "$timeParse": {
            "value":"2025-03-09T02:30:00",
            "format":"YYYY-MM-DDTHH:mm:ss",
            "zone":"America/New_York"
        }
    });
    let overlap = json!({
        "$timeParse": {
            "value":"2025-11-02T01:30:00",
            "format":"YYYY-MM-DDTHH:mm:ss",
            "zone":"America/New_York"
        }
    });
    let gap_add = json!({
        "$timeAdd": {
            "value":"2025-03-08T07:30:00Z",
            "duration":"P1D",
            "zone":"America/New_York"
        }
    });
    let overlap_add = json!({
        "$timeAdd": {
            "value":"2025-11-01T05:30:00Z",
            "duration":"P1D",
            "zone":"America/New_York"
        }
    });
    assert!(evaluate(&gap).is_err());
    assert!(evaluate(&overlap).is_err());
    assert!(evaluate(&gap_add).is_err());
    assert!(evaluate(&overlap_add).is_err());

    let transition_vectors = [
        (
            "America/New_York",
            "2025-03-09T02:30:00",
            "2025-11-02T01:30:00",
        ),
        (
            "Europe/Berlin",
            "2025-03-30T02:30:00",
            "2025-10-26T02:30:00",
        ),
        (
            "Australia/Sydney",
            "2025-10-05T02:30:00",
            "2025-04-06T02:30:00",
        ),
    ];
    for (zone, gap_value, overlap_value) in transition_vectors {
        for value in [gap_value, overlap_value] {
            let local = json!({
                "$timeParse": {
                    "value": value,
                    "format": "YYYY-MM-DDTHH:mm:ss",
                    "zone": zone
                }
            });
            assert!(evaluate(&local).is_err(), "{zone} {value}");
        }
    }
}

#[test]
fn epoch_conversions_check_ranges_and_truncate_toward_zero() {
    assert_eq!(
        evaluate(&json!({"$timeToEpoch":{"value":"1969-12-31T23:59:59.500Z"}})).unwrap(),
        json!(0)
    );
    assert_eq!(
        evaluate(
            &json!({"$timeToEpoch":{"value":"1969-12-31T23:59:59.500Z","unit":"milliseconds"}})
        )
        .unwrap(),
        json!(-500)
    );
    assert_eq!(
        evaluate(&json!({"$epochToTime":{"value":-500,"unit":"milliseconds"}})).unwrap(),
        json!("1969-12-31T23:59:59.500Z")
    );
    for endpoint in ["0000-01-01T00:00:00Z", "9999-12-31T23:59:59Z"] {
        let seconds = evaluate(&json!({"$timeToEpoch":{"value":endpoint}})).unwrap();
        assert_eq!(
            evaluate(&json!({"$epochToTime":{"value":seconds}})).unwrap(),
            json!(endpoint)
        );
    }
}

#[test]
fn literal_time_zones_are_checked_when_the_plan_is_registered() {
    let invalid = json!({
        "$toZone": {"value":"2025-01-01T00:00:00Z","zone":"Mars/Olympus_Mons"}
    });
    let dynamic = json!({
        "$toZone": {"value":"2025-01-01T00:00:00Z","zone":"@event.zone"}
    });
    assert!(ExprPlan::compile(&invalid).is_err());
    let plan = ExprPlan::compile(&dynamic).expect("dynamic zone is checked at evaluation time");
    let event = json!({"zone":"Mars/Olympus_Mons"});
    assert!(
        plan.evaluate(&Env {
            event: &event,
            ..Env::empty()
        })
        .is_err()
    );
}

#[test]
fn invalid_timestamps_and_durations_do_not_echo_input_values() {
    let secret = "private-timestamp-marker";
    let invalid = json!({"$timeParse":{"value":secret}});
    let error = evaluate(&invalid).unwrap_err();
    assert!(!error.to_string().contains(secret));
    let leap_second = json!({"$timeParse":{"value":"2016-12-31T23:59:60Z"}});
    assert!(evaluate(&leap_second).is_err());
}

#[test]
fn instant_and_zone_conversions_enforce_the_supported_year_range() {
    assert!(
        evaluate(&json!({
            "$timeParse":{"value":"0000-01-01T00:00:00+14:00"}
        }))
        .is_err()
    );
    assert!(
        evaluate(&json!({
            "$timeParse":{"value":"9999-12-31T23:00:00-02:00"}
        }))
        .is_err()
    );
    assert!(
        evaluate(&json!({
            "$toZone":{"value":"0000-01-01T00:00:00Z","zone":"Etc/GMT+12"}
        }))
        .is_err()
    );
}

proptest! {
    #[test]
    fn parse_format_round_trips_cover_rfc3339_seconds_and_nanos(
        seconds in 946_684_800_i64..2_145_916_800_i64,
        nanos in 0_u32..1_000_000_000_u32
    ) {
        let instant = DateTime::<Utc>::from_timestamp(seconds, nanos).unwrap();
        let source = instant.to_rfc3339_opts(SecondsFormat::AutoSi, true);
        let parsed = evaluate(&json!({"$timeParse":{"value":source}})).unwrap();
        let formatted = evaluate(&json!({"$timeFormat":{"value":parsed,"format":"RFC3339"}})).unwrap();
        prop_assert_eq!(formatted, json!(source));
    }

    #[test]
    fn time_add_then_difference_returns_the_same_signed_second_count(
        seconds in 946_684_800_i64..2_145_916_800_i64,
        delta in -100_000_i64..100_000_i64
    ) {
        let start = DateTime::<Utc>::from_timestamp(seconds, 0).unwrap().to_rfc3339();
        let duration = if delta < 0 {
            format!("-PT{}S", delta.unsigned_abs())
        } else {
            format!("PT{delta}S")
        };
        let end = evaluate(&json!({"$timeAdd":{"value":start,"duration":duration}})).unwrap();
        let difference = evaluate(&json!({"$timeDiff":{"from":start,"to":end,"unit":"seconds"}})).unwrap();
        prop_assert_eq!(difference, json!(delta));
    }

    #[test]
    fn time_comparison_is_monotone_for_ordered_instants(
        left_seconds in 946_684_800_i64..2_145_916_800_i64,
        right_seconds in 946_684_800_i64..2_145_916_800_i64
    ) {
        let left = DateTime::<Utc>::from_timestamp(left_seconds, 0).unwrap().to_rfc3339();
        let right = DateTime::<Utc>::from_timestamp(right_seconds, 0).unwrap().to_rfc3339();
        let ordering = evaluate(&json!({"$timeCompare":{"left":left,"right":right}})).unwrap();
        let expected = if left_seconds < right_seconds {
            -1
        } else if left_seconds > right_seconds {
            1
        } else {
            0
        };
        prop_assert_eq!(ordering, json!(expected));
    }

    #[test]
    fn month_addition_matches_clamped_chrono_calendar_arithmetic(
        year in 100_i32..9_000_i32,
        month in 1_u32..13_u32,
        month_offset in -12_i64..13_i64
    ) {
        let first = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
        let start = first
            .checked_add_months(Months::new(1))
            .unwrap()
            .checked_sub_signed(Duration::days(1))
            .unwrap();
        let expected = if month_offset < 0 {
            start.checked_sub_months(Months::new(month_offset.unsigned_abs() as u32)).unwrap()
        } else {
            start.checked_add_months(Months::new(month_offset as u32)).unwrap()
        };
        let result = evaluate(&json!({"$dateAddMonths":{"value":start.format("%Y-%m-%d").to_string(),"months":month_offset}})).unwrap();
        prop_assert_eq!(result, json!(expected.format("%Y-%m-%d").to_string()));
    }
}
