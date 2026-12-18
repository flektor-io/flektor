#![no_main]

use flektor_core::expressions::{Env, Expr};
use libfuzzer_sys::fuzz_target;
use serde_json::json;

const MAX_REGEX_PATTERN_BYTES: usize = 4_096;
const MAX_FUZZ_INPUT_BYTES: usize = 65_536;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_FUZZ_INPUT_BYTES {
        return;
    }
    let split = data
        .first()
        .copied()
        .map_or(0, usize::from)
        .min(data.len().saturating_sub(1))
        .min(MAX_REGEX_PATTERN_BYTES);
    let pattern = String::from_utf8_lossy(&data[..split]);
    let text = String::from_utf8_lossy(&data[split..]);
    let event = json!({"pattern": pattern, "text": text});
    let environment = Env {
        event: &event,
        ..Env::empty()
    };
    let regex = json!({
        "$regexTest": {"pattern": "@event.pattern", "value": "@event.text"}
    });
    if let Ok(expression) = Expr::compile(&regex) {
        let _ = expression.evaluate(&environment);
    }

    let json_text = String::from_utf8_lossy(data);
    let parser = json!({"$jsonParse": [json_text]});
    if let Ok(expression) = Expr::compile(&parser) {
        let _ = expression.evaluate(&Env::empty());
    }
});
