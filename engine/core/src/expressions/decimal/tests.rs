use std::fs;
use std::iter::repeat_n as IterRepeatN;
use std::path::Path;

use super::numeric::{Decimal, parse_json_value, to_json_value};
use super::{DecimalOptions, DecimalProgram, MAX_PRECISION, RoundingMode};
use proptest::prelude::*;
use serde_json::json;
use std::cmp::Ordering;

fn parse(text: &str) -> Decimal {
    Decimal::parse(text, 38, RoundingMode::HalfEven).expect("decimal parses")
}

#[test]
fn decimal_parse_preserves_fraction_and_exponent_values() {
    assert_eq!(parse("12.300").to_text(), "12.3");
    assert_eq!(parse("1.25e2").to_text(), "125");
    assert_eq!(parse("1.25e-2").to_text(), "0.0125");
    assert_eq!(parse("-0").to_text(), "0");
}

#[test]
fn decimal_parse_rejects_malformed_and_unbounded_exponents() {
    for value in ["", ".", "1.2.3", "--1", "1e", "1e65", "1x"] {
        assert!(
            Decimal::parse(value, 34, RoundingMode::HalfEven).is_err(),
            "{value}"
        );
    }
}

#[test]
fn addition_and_subtraction_align_scales_and_normalize() {
    assert_eq!(
        parse("1.25")
            .checked_add(parse("0.75"), 34, RoundingMode::HalfEven)
            .expect("sum")
            .to_text(),
        "2"
    );
    assert_eq!(
        parse("1")
            .checked_sub(parse("1.125"), 34, RoundingMode::HalfEven)
            .expect("difference")
            .to_text(),
        "-0.125"
    );
}

#[test]
fn multiplication_and_division_are_exact_when_the_result_terminates() {
    let product = parse("12.5")
        .checked_mul(parse("0.08"), 34, RoundingMode::HalfEven)
        .expect("product");
    let quotient = parse("10")
        .checked_div(parse("4"), 34, RoundingMode::HalfEven)
        .expect("quotient");

    assert_eq!(product.to_text(), "1");
    assert_eq!(quotient.to_text(), "2.5");
}

#[test]
fn repeating_division_uses_the_requested_precision_and_rounding() {
    let quotient = parse("1")
        .checked_div(parse("3"), 12, RoundingMode::HalfEven)
        .expect("quotient");
    assert_eq!(quotient.to_text(), "0.333333333333");
}

#[test]
fn remainder_keeps_the_sign_of_the_dividend() {
    let positive = parse("7.5")
        .checked_rem(parse("2"), 34, RoundingMode::HalfEven)
        .expect("remainder");
    let negative = parse("-7.5")
        .checked_rem(parse("2"), 34, RoundingMode::HalfEven)
        .expect("remainder");
    assert_eq!(positive.to_text(), "1.5");
    assert_eq!(negative.to_text(), "-1.5");
}

#[test]
fn integer_power_obeys_the_sign_of_its_exponent() {
    let positive = parse("1.25")
        .checked_pow(2, 34, RoundingMode::HalfEven)
        .expect("power");
    let reciprocal = parse("2")
        .checked_pow(-3, 34, RoundingMode::HalfEven)
        .expect("reciprocal power");
    assert_eq!(positive.to_text(), "1.5625");
    assert_eq!(reciprocal.to_text(), "0.125");
}

#[test]
fn decimal_comparison_is_exact_across_scales_and_signs() {
    assert_eq!(
        parse("1.200").compare(parse("1.2")).expect("compare"),
        Ordering::Equal
    );
    assert_eq!(
        parse("-0.03").compare(parse("-0.02")).expect("compare"),
        Ordering::Less
    );
    assert_eq!(
        parse("9007199254740992")
            .compare(parse("9007199254740993"))
            .expect("compare"),
        Ordering::Less
    );
}

#[test]
fn decimal_zero_compares_correctly_with_positive_and_negative_values() {
    assert_eq!(
        parse("0").compare(parse("0.1")).expect("compare"),
        Ordering::Less
    );
    assert_eq!(
        parse("0").compare(parse("-0.001")).expect("compare"),
        Ordering::Greater
    );
    assert_eq!(
        parse("0").compare(parse("0.00")).expect("compare"),
        Ordering::Equal
    );
}

#[test]
fn all_rounding_modes_handle_positive_and_negative_ties() {
    let cases = [
        (RoundingMode::TowardZero, "2", "-2"),
        (RoundingMode::AwayFromZero, "3", "-3"),
        (RoundingMode::Ceiling, "3", "-2"),
        (RoundingMode::Floor, "2", "-3"),
        (RoundingMode::HalfEven, "2", "-2"),
        (RoundingMode::HalfAwayFromZero, "3", "-3"),
        (RoundingMode::HalfTowardZero, "2", "-2"),
        (RoundingMode::HalfCeiling, "3", "-2"),
        (RoundingMode::HalfFloor, "2", "-3"),
    ];
    for (mode, positive, negative) in cases {
        assert_eq!(
            parse("2.5")
                .round_to_scale(0, mode)
                .expect("round")
                .to_text(),
            positive
        );
        assert_eq!(
            parse("-2.5")
                .round_to_scale(0, mode)
                .expect("round")
                .to_text(),
            negative
        );
    }
}

#[test]
fn floor_ceiling_and_truncation_have_distinct_negative_results() {
    assert_eq!(
        parse("-1.2")
            .round_to_scale(0, RoundingMode::Floor)
            .expect("floor")
            .to_text(),
        "-2"
    );
    assert_eq!(
        parse("-1.2")
            .round_to_scale(0, RoundingMode::Ceiling)
            .expect("ceil")
            .to_text(),
        "-1"
    );
    assert_eq!(
        parse("-1.2")
            .round_to_scale(0, RoundingMode::TowardZero)
            .expect("trunc")
            .to_text(),
        "-1"
    );
}

#[test]
fn square_root_returns_exact_integer_roots_and_rounds_irrational_roots() {
    assert_eq!(
        parse("144")
            .sqrt(34, RoundingMode::HalfEven)
            .expect("root")
            .to_text(),
        "12"
    );
    let root = parse("2").sqrt(16, RoundingMode::HalfEven).expect("root");
    assert_eq!(root.to_text(), "1.414213562373095");
}

#[test]
fn json_output_uses_a_number_only_when_canonical_round_trip_is_safe_and_exact() {
    let ordinary = to_json_value(parse("1.25"), false).expect("json number");
    let large_integer = to_json_value(parse("9007199254740993"), false).expect("decimal string");
    let forced = to_json_value(parse("1.25"), true).expect("forced string");

    assert_eq!(ordinary, json!(1.25));
    assert_eq!(large_integer, json!("9007199254740993"));
    assert_eq!(forced, json!("1.25"));
}

#[test]
fn decimal_output_matches_the_shared_contract_fixture_and_canonical_bytes() {
    let fixture_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../contracts/1.0.0/fixtures/decimal-output-profile.json");
    let fixture_source =
        fs::read_to_string(fixture_path).expect("decimal output fixture is readable");
    let fixture: serde_json::Value =
        serde_json::from_str(&fixture_source).expect("decimal output fixture is valid JSON");
    let cases = fixture["cases"].as_array().expect("fixture cases");

    for case in cases {
        let input = case["input"].as_str().expect("decimal input");
        let force_string = case["as"].as_str() == Some("string");
        let actual = to_json_value(parse(input), force_string).expect("decimal output");
        assert_eq!(actual, case["output"], "{}", case["name"]);
        assert_eq!(
            serde_json::to_string(&actual).expect("canonical scalar JSON"),
            case["canonicalJson"].as_str().expect("canonical bytes"),
            "{}",
            case["name"]
        );
    }
}

#[test]
fn json_numeric_variables_accept_exact_decimal_strings_and_numbers() {
    assert_eq!(
        parse_json_value(
            &json!("12345678901234567890.125"),
            34,
            RoundingMode::HalfEven
        )
        .expect("string variable")
        .to_text(),
        "12345678901234567890.125"
    );
    assert_eq!(
        parse_json_value(&json!(2), 34, RoundingMode::HalfEven)
            .expect("number variable")
            .to_text(),
        "2"
    );
}

#[test]
fn precision_and_exponent_bounds_are_enforced() {
    let error = Decimal::parse("1", MAX_PRECISION + 1, RoundingMode::HalfEven)
        .expect_err("precision is capped");
    assert_eq!(error.code().as_str(), "decimal_syntax");
    assert!(
        parse("1e64")
            .checked_pow(3, 34, RoundingMode::HalfEven)
            .is_err()
    );
}

proptest! {
    #[test]
    fn addition_is_commutative_for_bounded_integer_inputs(left in -1_000_000i64..1_000_000, right in -1_000_000i64..1_000_000) {
        let left = Decimal::from_i128(i128::from(left));
        let right = Decimal::from_i128(i128::from(right));
        let forward = left.checked_add(right, 34, RoundingMode::HalfEven).expect("sum");
        let reverse = right.checked_add(left, 34, RoundingMode::HalfEven).expect("sum");
        prop_assert_eq!(forward, reverse);
    }

    #[test]
    fn multiplying_by_one_preserves_bounded_decimal_values(coefficient in -1_000_000i64..1_000_000, scale in 0i32..8) {
        let value = Decimal::parse(
            &format!("{coefficient}e-{scale}"),
            34,
            RoundingMode::HalfEven,
        ).expect("decimal");
        let product = value.checked_mul(Decimal::ONE, 34, RoundingMode::HalfEven).expect("product");
        prop_assert_eq!(value, product);
    }

    #[test]
    fn rounding_is_idempotent_and_monotonic_for_every_mode(
        left_coefficient in -1_000_000i64..1_000_000,
        right_coefficient in -1_000_000i64..1_000_000,
        left_scale in 0i32..8,
        right_scale in 0i32..8,
        target_scale in 0i32..8,
        mode_index in 0usize..9,
    ) {
        let modes = [
            RoundingMode::TowardZero,
            RoundingMode::AwayFromZero,
            RoundingMode::Ceiling,
            RoundingMode::Floor,
            RoundingMode::HalfEven,
            RoundingMode::HalfAwayFromZero,
            RoundingMode::HalfTowardZero,
            RoundingMode::HalfCeiling,
            RoundingMode::HalfFloor,
        ];
        let mode = modes[mode_index];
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

        let rounded_left = left.round_to_scale(target_scale, mode).expect("rounded left");
        let rounded_twice = rounded_left
            .round_to_scale(target_scale, mode)
            .expect("rounded a second time");
        prop_assert_eq!(rounded_left, rounded_twice);

        let (lower, upper) = if left.compare(right).expect("comparison") == Ordering::Greater {
            (right, left)
        } else {
            (left, right)
        };
        let rounded_lower = lower.round_to_scale(target_scale, mode).expect("rounded lower");
        let rounded_upper = upper.round_to_scale(target_scale, mode).expect("rounded upper");
        prop_assert!(
            rounded_lower.compare(rounded_upper).expect("rounded comparison") != Ordering::Greater
        );
    }
}

#[test]
fn formula_limits_reject_excessive_length_nodes_depth_and_variables() {
    let options = DecimalOptions::default();
    assert!(DecimalProgram::compile(&format!("1{}", " ".repeat(4_096)), &[], options).is_err());

    let many_nodes = IterRepeatN("1", 600).collect::<Vec<_>>().join("+");
    assert!(DecimalProgram::compile(&many_nodes, &[], options).is_err());

    let deeply_nested = format!("{}1{}", "(".repeat(65), ")".repeat(65));
    assert!(DecimalProgram::compile(&deeply_nested, &[], options).is_err());

    let names = (0..129)
        .map(|index| format!("v{index}"))
        .collect::<Vec<_>>();
    let name_refs = names.iter().map(String::as_str).collect::<Vec<_>>();
    assert!(DecimalProgram::compile("v0", &name_refs, options).is_err());
}

#[test]
fn default_options_match_the_documented_default_precision_and_rounding() {
    assert_eq!(DecimalOptions::default().precision, 34);
    assert_eq!(DecimalOptions::default().rounding, RoundingMode::HalfEven);
}

#[test]
fn formula_parser_respects_precedence_unary_operators_and_right_associative_power() {
    let options = DecimalOptions::default();
    let cases = [
        ("1 + 2 * 3", "7"),
        ("-(1.25 + 0.75)", "-2"),
        ("3 ^ 2 ^ 2", "81"),
        ("-7 % 3", "-1"),
    ];
    for (formula, expected) in cases {
        let program = DecimalProgram::compile(formula, &[], options).expect("formula compiles");
        let result = program.evaluate(&[]).expect("formula evaluates");
        assert_eq!(
            result,
            json!(expected.parse::<i64>().expect("integer")),
            "{formula}"
        );
    }
}

#[test]
fn formula_comparisons_logical_operators_and_ternaries_return_booleans_or_values() {
    let options = DecimalOptions::default();
    let boolean = DecimalProgram::compile("1 < 2 && true", &[], options)
        .expect("boolean formula")
        .evaluate(&[])
        .expect("boolean result");
    let selected = DecimalProgram::compile("1 < 2 ? 3 : 4", &[], options)
        .expect("ternary formula")
        .evaluate(&[])
        .expect("ternary result");
    assert_eq!(boolean, json!(true));
    assert_eq!(selected, json!(3));
}

#[test]
fn formula_logical_and_conditional_branches_short_circuit() {
    let options = DecimalOptions::default();
    for (formula, expected) in [
        ("false && (1 / 0 > 2)", json!(false)),
        ("true || (1 / 0 > 2)", json!(true)),
        ("false ? 1 / 0 : 7", json!(7)),
    ] {
        let result = DecimalProgram::compile(formula, &[], options)
            .expect("formula compiles")
            .evaluate(&[])
            .expect("unused branch is skipped");
        assert_eq!(result, expected, "{formula}");
    }
}

#[test]
fn tier_one_formula_functions_work_with_their_declared_arities() {
    let options = DecimalOptions::default();
    let cases = [
        ("abs(-2.5)", json!(2.5)),
        ("min(3, 1, 2)", json!(1)),
        ("max(3, 1, 2)", json!(3)),
        ("sum(1, 2, 3)", json!(6)),
        ("avg(2, 4)", json!(3)),
        ("floor(-1.2)", json!(-2)),
        ("ceil(-1.2)", json!(-1)),
        ("trunc(-1.2)", json!(-1)),
        ("sign(-0.2)", json!(-1)),
        ("clamp(9, 1, 5)", json!(5)),
        ("mod(7, 3)", json!(1)),
        ("pow(2, 3)", json!(8)),
        ("round(2.5, 0, HALF_AWAY_FROM_ZERO)", json!(3)),
    ];
    for (formula, expected) in cases {
        let result = DecimalProgram::compile(formula, &[], options)
            .expect("formula compiles")
            .evaluate(&[])
            .expect("function evaluates");
        assert_eq!(result, expected, "{formula}");
    }
}

#[test]
fn tier_two_transcendentals_match_higher_precision_decimal_references() {
    let options = DecimalOptions::default();
    let reference_options = DecimalOptions {
        precision: MAX_PRECISION,
        ..options
    };
    let cases = [
        ("exp(1)", "2.718281828459045235360287471352662"),
        ("ln(2)", "0.6931471805599453094172321214581766"),
        ("log10(100)", "2"),
        ("cbrt(-8)", "-2"),
        ("nthRoot(2, 3)", "1.259921049894873164767210607278228"),
    ];
    for (formula, expected) in cases {
        let result = DecimalProgram::compile(formula, &[], options)
            .expect("formula compiles")
            .evaluate(&[])
            .expect("function evaluates");
        let rendered = match result {
            serde_json::Value::String(value) => value,
            serde_json::Value::Number(value) => value.to_string(),
            other => panic!("unexpected result kind: {other}"),
        };
        assert_eq!(rendered, expected, "{formula}");

        let reference = DecimalProgram::compile(formula, &[], reference_options)
            .expect("reference formula compiles")
            .evaluate(&[])
            .expect("higher-precision function evaluates");
        let reference_text = match reference {
            serde_json::Value::String(value) => value,
            serde_json::Value::Number(value) => value.to_string(),
            other => panic!("unexpected reference result kind: {other}"),
        };
        let rounded_reference =
            Decimal::parse(&reference_text, options.precision, options.rounding)
                .expect("higher-precision reference parses")
                .to_text();
        assert_eq!(rendered, rounded_reference, "higher-precision {formula}");
    }
}

#[test]
fn formula_variables_are_resolved_to_compile_time_slots() {
    let options = DecimalOptions::default();
    let names = ["price", "tax"];
    let values = [json!("12.50"), json!("0.20")];
    let program = DecimalProgram::compile("price * tax", &names, options).expect("formula");
    let result = program.evaluate(&values).expect("evaluation");
    assert_eq!(result, json!(2.5));
}

#[test]
fn constant_subexpressions_are_folded_during_compilation() {
    let program = DecimalProgram::compile("(1 + 2) * 3", &[], DecimalOptions::default())
        .expect("formula compiles");
    assert_eq!(program.instructions.len(), 1);
    assert_eq!(program.evaluate(&[]).expect("result"), json!(9));
}

#[test]
fn parser_reports_stable_private_errors_for_invalid_formulas() {
    for formula in ["sin(1)", "unknown", "sum()", "round(1, 2, nope)", "1 = 2"] {
        let error = DecimalProgram::compile(formula, &[], DecimalOptions::default())
            .expect_err("invalid formula");
        assert_eq!(error.code().as_str(), "decimal_syntax");
        assert_eq!(error.to_string(), "<redacted>");
    }
}
