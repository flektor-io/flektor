use fasteval::{Compiler, Evaler};
use serde_json::{Number, Value};
use std::collections::BTreeMap;

use flektor_contracts::domain::utils::JsonMap;

use crate::ExprError;

/// Maximum number of bytes accepted in a `$math` formula.
pub const MAX_FORMULA_LEN: usize = 4_096;
/// Maximum number of numeric variables accepted by `$math`.
pub const MAX_VARS: usize = 128;
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const MAX_SAFE_INTEGER_F64: f64 = 9_007_199_254_740_991.0;
/// Function names permitted in deterministic `$math` formulas.
pub const ALLOWED_FUNCTIONS: &[&str] =
    &["abs", "min", "max", "floor", "ceil", "round", "int", "sign"];

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
/// Validation, compilation, or evaluation failure for a `$math` expression.
pub enum MathError {
    /// The input is not a formula string or an object with a formula string.
    #[error("$math requires an object with a \"formula\" string")]
    Shape,
    /// The formula exceeds the configured maximum byte length.
    #[error("$math formula is {0} characters, over the {MAX_FORMULA_LEN} limit")]
    FormulaTooLong(usize),
    /// The formula has more variables than the supported maximum.
    #[error("$math declares {0} variables, over the {MAX_VARS} limit")]
    TooManyVars(usize),
    /// The formula calls a function that is not allowed by the deterministic profile.
    #[error(
        "$math does not allow the function \"<redacted>\": its result is not identical across \
         platforms, and a suspended execution may resume on another machine. Allowed: <redacted>"
    )]
    ForbiddenFunction(String, String),
    /// A formula variable is not a supported numeric value.
    #[error("$math variable \"<redacted>\" is not a number")]
    NonNumericVar(String),
    /// The formula could not be parsed.
    #[error("$math could not parse the formula: <redacted>")]
    Parse(String),
    /// The compiled formula failed during evaluation.
    #[error("$math evaluation failed: <redacted>")]
    Eval(String),
    /// The formula produced a non-finite numeric result.
    #[error("$math produced <redacted>, which is not a finite number")]
    NotFinite(String),
    /// An integer result is not exactly representable by the supported JSON number profile.
    #[error("$math integer is outside the exactly representable range")]
    IntegerOutsideSafeRange,
}

impl From<MathError> for ExprError {
    fn from(error: MathError) -> Self {
        Self::Message(match error {
            MathError::ForbiddenFunction(name, allowed) => [
                "$math does not allow the function \"",
                &name,
                "\": its result is not identical across platforms. Allowed: ",
                &allowed,
            ]
            .concat(),
            MathError::NonNumericVar(name) => {
                ["$math variable \"", &name, "\" is not a number"].concat()
            }
            MathError::Parse(reason) => ["$math could not parse the formula: ", &reason].concat(),
            MathError::Eval(reason) => ["$math evaluation failed: ", &reason].concat(),
            other => other.to_string(),
        })
    }
}

/// Formula and optional variable map parsed from one `$math` input value.
pub struct MathExpression<'a> {
    /// Formula text to parse and evaluate.
    pub formula: &'a str,
    /// Optional named values referenced by the formula.
    pub vars: Option<&'a JsonMap>,
}

/// Parses, validates, and evaluates deterministic `$math` expressions.
pub struct MathEvaluator;

/// A parsed math formula held by a compiled expression plan.
///
/// The slab owns fasteval's instruction storage, so evaluations can reuse the
/// parsed formula without reparsing or compiling it for each environment.
#[derive(Debug)]
pub(crate) struct MathProgram {
    slab: fasteval::Slab,
    instruction: fasteval::Instruction,
}

impl MathEvaluator {
    /// Parses a formula string or `$math` object without evaluating it.
    pub fn parse_shape(raw: &Value) -> Result<MathExpression<'_>, MathError> {
        match raw {
            Value::String(formula) => Ok(MathExpression {
                formula,
                vars: None,
            }),
            Value::Object(map) => {
                let formula = map
                    .get("formula")
                    .and_then(Value::as_str)
                    .ok_or(MathError::Shape)?;
                let vars = map.get("vars").and_then(Value::as_object);
                Ok(MathExpression { formula, vars })
            }
            _ => Err(MathError::Shape),
        }
    }

    /// Validates formula syntax constraints and the declared variable count.
    pub fn validate(raw: &Value) -> Result<(), MathError> {
        let expression = MathEvaluator::parse_shape(raw)?;
        MathEvaluator::guard_formula(expression.formula)?;
        if let Some(vars) = expression.vars
            && vars.len() > MAX_VARS
        {
            return Err(MathError::TooManyVars(vars.len()));
        }
        Ok(())
    }

    fn guard_formula(formula: &str) -> Result<(), MathError> {
        if formula.len() > MAX_FORMULA_LEN {
            return Err(MathError::FormulaTooLong(formula.len()));
        }
        for name in MathEvaluator::called_functions(formula) {
            if !ALLOWED_FUNCTIONS.contains(&name.as_str()) {
                return Err(MathError::ForbiddenFunction(
                    name,
                    ALLOWED_FUNCTIONS.join(", "),
                ));
            }
        }
        Ok(())
    }

    fn called_functions(formula: &str) -> Vec<String> {
        let bytes = formula.as_bytes();
        let mut names = Vec::new();
        let mut start: Option<usize> = None;
        for (index, byte) in bytes.iter().enumerate() {
            let is_ident = byte.is_ascii_alphanumeric() || *byte == b'_';
            match (start, is_ident) {
                (None, true) => start = Some(index),
                (Some(from), false) => {
                    let next = bytes[index..]
                        .iter()
                        .copied()
                        .find(|candidate| !candidate.is_ascii_whitespace());
                    if matches!(next, Some(b'(' | b'[')) {
                        names.push(formula[from..index].to_string());
                    }
                    start = None;
                }
                _ => {}
            }
        }
        names
    }

    /// Evaluates a formula with the supplied resolved variables.
    pub fn evaluate(formula: &str, resolved: &JsonMap) -> Result<Value, MathError> {
        let program = MathProgram::compile(formula)?;
        program.evaluate(resolved)
    }

    pub(crate) fn compile_program(formula: &str) -> Result<MathProgram, MathError> {
        MathProgram::compile(formula)
    }

    pub(crate) fn evaluate_program(
        program: &MathProgram,
        resolved: &JsonMap,
    ) -> Result<Value, MathError> {
        program.evaluate(resolved)
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: finite floats are JSON numbers."
    )]
    fn normalize_result(result: f64) -> Result<Value, MathError> {
        if !result.is_finite() {
            return Err(MathError::NotFinite("<redacted>".to_owned()));
        }
        if Self::is_unsafe_integer(result) {
            return Err(MathError::IntegerOutsideSafeRange);
        }
        let number = if result.fract() == 0.0 {
            if result < 0.0 {
                Number::from(result as i64)
            } else {
                Number::from(result as u64)
            }
        } else {
            Number::from_f64(result).expect("finite floats are JSON numbers")
        };
        Ok(Value::Number(number))
    }

    fn is_unsafe_integer(value: f64) -> bool {
        value.fract() == 0.0 && value.abs() > MAX_SAFE_INTEGER_F64
    }

    #[cfg(any())]
    pub fn evaluate(_formula: &str, _resolved: &JsonMap) -> Result<Value, MathError> {
        Err(MathError::Eval(
            "$math requires the \"math\" feature of flektor".into(),
        ))
    }
}

impl MathProgram {
    fn compile(formula: &str) -> Result<Self, MathError> {
        MathEvaluator::guard_formula(formula)?;
        let mut slab = fasteval::Slab::new();
        let parsed = fasteval::Parser::new()
            .parse(formula, &mut slab.ps)
            .map_err(|err| MathError::Parse(err.to_string()))?;
        let instruction = parsed.from(&slab.ps).compile(&slab.ps, &mut slab.cs);
        Ok(Self { slab, instruction })
    }

    fn evaluate(&self, resolved: &JsonMap) -> Result<Value, MathError> {
        if resolved.len() > MAX_VARS {
            return Err(MathError::TooManyVars(resolved.len()));
        }

        let mut vars: BTreeMap<String, f64> = BTreeMap::new();
        for (name, value) in resolved {
            let number = match value {
                Value::Number(number) => {
                    let parsed = number.as_f64();
                    if number
                        .as_i64()
                        .is_some_and(|value| value.unsigned_abs() > MAX_SAFE_INTEGER)
                        || number
                            .as_u64()
                            .is_some_and(|value| value > MAX_SAFE_INTEGER)
                        || parsed.is_some_and(MathEvaluator::is_unsafe_integer)
                    {
                        return Err(MathError::IntegerOutsideSafeRange);
                    }
                    parsed
                }
                Value::Bool(flag) => Some(if *flag { 1.0 } else { 0.0 }),
                _ => None,
            }
            .ok_or_else(|| MathError::NonNumericVar(name.clone()))?;
            vars.insert(name.clone(), number);
        }

        let result = self
            .instruction
            .eval(&self.slab, &mut vars)
            .map_err(|err| MathError::Eval(err.to_string()))?;
        MathEvaluator::normalize_result(result)
    }
}

#[cfg(test)]
mod tests {
    use super::{JsonMap, MAX_FORMULA_LEN, MAX_VARS, MathError, MathEvaluator, Value};
    use flektor_contracts::domain::utils::CanonicalJson;
    use serde_json::json;

    fn vars(pairs: &[(&str, Value)]) -> JsonMap {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_string(), value.clone()))
            .collect()
    }

    fn too_many_vars() -> JsonMap {
        (0..=MAX_VARS)
            .map(|index| (format!("v{index}"), json!(1)))
            .collect()
    }

    #[test]
    fn reviewed_fasteval_profile_matches_the_compatibility_corpus() {
        let corpus: [(&str, f64); 11] = [
            ("2 + 3 * 4", 14.0),
            ("(2 + 3) * 4", 20.0),
            ("2 ^ 10", 1_024.0),
            ("9 ^ 0.5", 3.0),
            ("17 % 5", 2.0),
            ("min(2, max(7, 3))", 2.0),
            ("ceil(3.2) + floor(1.8)", 5.0),
            ("round(3.5)", 4.0),
            ("int(-3.7)", -3.0),
            ("1e-6", 0.000_001),
            ("2 < 3", 1.0),
        ];

        for (formula, expected) in corpus {
            let result = MathEvaluator::evaluate(formula, &JsonMap::new())
                .unwrap_or_else(|error| panic!("{formula}: {error}"));
            let actual = result.as_f64().expect("numeric result");
            assert_eq!(actual.to_bits(), expected.to_bits(), "{formula}");
        }

        let formula = "x + 1";
        let scope = vars(&[("x", json!(2))]);
        let result = MathEvaluator::evaluate(formula, &scope).expect("catalog example");
        assert_eq!(
            result.as_f64().expect("numeric result").to_bits(),
            3.0_f64.to_bits()
        );
    }

    #[test]
    fn reviewed_fasteval_profile_keeps_non_finite_and_unsafe_results_rejected() {
        for formula in ["1 / 0", "1e308 * 1e308", "NaN"] {
            assert!(
                matches!(
                    MathEvaluator::evaluate(formula, &JsonMap::new()),
                    Err(MathError::NotFinite(_))
                ),
                "{formula}"
            );
        }

        assert_eq!(
            MathEvaluator::evaluate("9007199254740991 + 1", &JsonMap::new()),
            Err(MathError::IntegerOutsideSafeRange)
        );
    }

    #[test]
    fn calls_separated_by_whitespace_or_brackets_are_still_checked() {
        for formula in [
            "sin (1)",
            "sin[1]",
            "sin \t(1)",
            "sin \n (1)",
            "print (\"x\")",
        ] {
            assert!(matches!(
                MathEvaluator::validate(&json!(formula)),
                Err(MathError::ForbiddenFunction(_, _))
            ));
        }
    }

    #[test]
    fn integral_results_are_normalized_and_unsafe_integers_are_rejected() {
        let empty = JsonMap::new();
        let normalized = MathEvaluator::evaluate("1 + 1", &empty).expect("small integer");
        assert_eq!(normalized, json!(2));
        assert_eq!(
            CanonicalJson::to_vec(&normalized).expect("canonical integer bytes"),
            b"2"
        );

        let fractional =
            MathEvaluator::evaluate("0.000001", &empty).expect("safe fractional number");
        assert_eq!(
            CanonicalJson::to_vec(&fractional).expect("canonical fractional bytes"),
            b"0.000001"
        );

        let too_large = vars(&[("a", json!(9_007_199_254_740_993_i64))]);
        assert_eq!(
            MathEvaluator::evaluate("a + 0", &too_large),
            Err(MathError::IntegerOutsideSafeRange)
        );
        assert_eq!(
            MathEvaluator::evaluate("9007199254740991 + 1", &empty),
            Err(MathError::IntegerOutsideSafeRange)
        );
    }

    #[test]
    fn a_formula_that_cannot_be_parsed_or_evaluated_is_reported() {
        // Arrange
        let unparseable = "1 +";
        let unknown_variable = "missing + 1";
        let overflowing = "1 / 0";

        // Act
        let parse_error = MathEvaluator::evaluate(unparseable, &JsonMap::new());
        let eval_error = MathEvaluator::evaluate(unknown_variable, &JsonMap::new());
        let infinite = MathEvaluator::evaluate(overflowing, &JsonMap::new());

        // Assert
        assert!(matches!(parse_error, Err(MathError::Parse(_))));
        assert!(matches!(eval_error, Err(MathError::Eval(_))));
        assert!(matches!(infinite, Err(MathError::NotFinite(_))));
    }

    #[test]
    fn a_formula_with_too_many_variables_is_rejected() {
        // Arrange
        let raw = json!({"formula": "1 + 1", "vars": Value::Object(too_many_vars())});

        // Act
        let result = MathEvaluator::validate(&raw);

        // Assert
        assert!(matches!(result, Err(MathError::TooManyVars(_))));
    }

    #[test]
    fn evaluating_with_too_many_variables_is_rejected() {
        // Arrange
        let resolved = too_many_vars();

        // Act
        let result = MathEvaluator::evaluate("1 + 1", &resolved);

        // Assert
        assert!(matches!(result, Err(MathError::TooManyVars(_))));
    }

    #[test]
    fn it_evaluates_a_formula_with_variables() {
        // Arrange
        let result = MathEvaluator::evaluate(
            "(base + extra) * rate",
            &vars(&[
                ("base", json!(100)),
                ("extra", json!(50)),
                ("rate", json!(0.21)),
            ]),
        )
        // Act
        .expect("expression evaluates");

        // Assert
        assert_eq!(result.as_f64().unwrap(), 31.5);
    }

    #[test]
    fn it_respects_operator_precedence_and_parentheses() {
        // Arrange
        let formulas = ["2 + 3 * 4", "(2 + 3) * 4"];

        // Act
        let values = formulas.map(|formula| {
            MathEvaluator::evaluate(formula, &JsonMap::new())
                .expect(formula)
                .as_f64()
                .expect("number")
        });

        // Assert
        assert_eq!(values, [14.0, 20.0]);
    }

    #[test]
    fn the_allowed_functions_work() {
        // Arrange
        let formulas = [
            "abs(-3)",
            "min(2, 7)",
            "max(2, 7)",
            "floor(3.7)",
            "ceil(3.2)",
            "round(3.5)",
            "int(3.7)",
            "sign(-2)",
        ];

        // Act
        let values = formulas.map(|formula| {
            MathEvaluator::evaluate(formula, &JsonMap::new())
                .expect(formula)
                .as_f64()
                .expect("number")
        });

        // Assert
        assert_eq!(values, [3.0, 2.0, 7.0, 3.0, 4.0, 4.0, 3.0, -1.0]);
    }

    #[test]
    fn transcendental_functions_are_rejected_with_the_reason() {
        // Arrange
        let formulas = ["sin(x)", "cos(1)", "log(10)", "exp(2)", "tan(0.5)"];
        let scope = vars(&[("x", json!(1))]);

        // Act
        let errors =
            formulas.map(|formula| MathEvaluator::evaluate(formula, &scope).expect_err(formula));

        // Assert
        assert!(
            errors
                .iter()
                .all(|error| matches!(error, MathError::ForbiddenFunction(_, _))),
            "{errors:?}"
        );
        assert!(
            errors
                .iter()
                .all(|error| error.to_string().contains("not identical across platforms")),
            "{errors:?}"
        );
    }

    #[test]
    fn integer_powers_are_exact() {
        // Arrange
        let formulas = ["2 ^ 10", "9 ^ 0.5"];

        // Act
        let values = formulas.map(|formula| {
            MathEvaluator::evaluate(formula, &JsonMap::new())
                .expect(formula)
                .as_f64()
                .expect("number")
        });

        // Assert
        assert_eq!(values, [1024.0, 3.0]);
    }

    #[test]
    fn a_division_by_zero_is_an_error_not_a_null() {
        // Arrange
        let formula = "1 / 0";

        // Act
        let error = MathEvaluator::evaluate(formula, &JsonMap::new()).expect_err("infinity");

        // Assert
        assert!(matches!(error, MathError::NotFinite(_)), "got {error}");
    }

    #[test]
    fn non_numeric_variables_are_rejected_by_name() {
        // Arrange
        let err = MathEvaluator::evaluate("total * 2", &vars(&[("total", json!("mucho"))]))
            // Act
            .expect_err("value is not a number");

        // Assert
        let MathError::NonNumericVar(name) = &err else {
            panic!("non-numeric variables use the typed error variant");
        };
        assert_eq!(name, "total");
        assert!(!err.to_string().contains(name));
        assert!(err.to_string().contains("<redacted>"));
    }

    #[test]
    fn booleans_count_as_one_and_zero() {
        // Arrange
        let result = MathEvaluator::evaluate(
            "aprobado * importe",
            &vars(&[("aprobado", json!(true)), ("importe", json!(250))]),
        )
        // Act
        .unwrap();

        // Assert
        assert_eq!(result.as_f64().unwrap(), 250.0);
    }

    #[test]
    fn oversized_formulas_are_rejected() {
        // Arrange
        let formula = "1 + ".repeat(MAX_FORMULA_LEN) + "1";

        // Act
        let err = MathEvaluator::evaluate(&formula, &JsonMap::new()).expect_err("demasiado larga");

        // Assert
        assert!(matches!(err, MathError::FormulaTooLong(_)));
    }

    #[test]
    fn the_shape_accepts_both_forms() {
        // Arrange
        let raw = json!({"formula": "1 + 1", "vars": {"a": 1}});

        // Act
        let object = MathEvaluator::parse_shape(&raw).unwrap();

        // Assert
        assert_eq!(object.formula, "1 + 1");
        assert!(object.vars.is_some());

        let raw = json!("1 + 1");
        let shorthand = MathEvaluator::parse_shape(&raw).unwrap();
        assert_eq!(shorthand.formula, "1 + 1");
        assert!(shorthand.vars.is_none());

        assert!(MathEvaluator::parse_shape(&json!([1, 2])).is_err());
        assert!(MathEvaluator::parse_shape(&json!({"vars": {}})).is_err());
    }

    #[test]
    fn validation_catches_forbidden_functions_without_evaluating() {
        // Arrange
        let forbidden = json!({"formula": "sin(1)"});
        let allowed = json!({"formula": "round(1.5)"});

        // Act
        let rejected = MathEvaluator::validate(&forbidden);
        let accepted = MathEvaluator::validate(&allowed);

        // Assert
        assert!(rejected.is_err());
        assert!(accepted.is_ok());
    }

    #[test]
    fn function_extraction_ignores_variables() {
        // Arrange
        let plain = "(base + extra) * rate";
        let nested = "min(a, max(b, c))";

        // Act
        let without_calls = MathEvaluator::called_functions(plain);
        let with_calls = MathEvaluator::called_functions(nested);

        // Assert
        assert_eq!(without_calls, Vec::<String>::new());
        assert_eq!(with_calls, vec!["min", "max"]);
    }
}
