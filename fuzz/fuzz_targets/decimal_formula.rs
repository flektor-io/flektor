#![no_main]

use flektor_core::expressions::{Env, OperatorEvaluator};
use libfuzzer_sys::fuzz_target;
use serde_json::json;

const MAX_FORMULA_BYTES: usize = 4_096;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_FORMULA_BYTES {
        return;
    }
    let Ok(formula) = std::str::from_utf8(data) else {
        return;
    };
    let input = json!({
        "formula": formula,
        "precision": 38,
        "as": "string",
    });
    let _ = OperatorEvaluator::evaluate_operator("$decimal", &input, &Env::empty());
});
