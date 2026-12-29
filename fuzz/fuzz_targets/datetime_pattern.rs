#![no_main]

use flektor_core::expressions::{Env, Expr};
use libfuzzer_sys::fuzz_target;
use serde_json::json;

const MAX_FUZZ_INPUT_BYTES: usize = 65_536;
const MAX_PATTERN_BYTES: usize = 64;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_FUZZ_INPUT_BYTES {
        return;
    }
    let Some((&split_byte, payload)) = data.split_first() else {
        return;
    };
    let split = usize::from(split_byte)
        .min(payload.len())
        .min(MAX_PATTERN_BYTES);
    let pattern = String::from_utf8_lossy(&payload[..split]);
    let value = String::from_utf8_lossy(&payload[split..]);
    let event = json!({
        "pattern": pattern,
        "value": value,
        "zone": "America/New_York"
    });
    let environment = Env {
        event: &event,
        ..Env::empty()
    };
    let expression = json!({
        "$timeParse": {
            "value": "@event.value",
            "format": "@event.pattern",
            "zone": "@event.zone"
        }
    });
    if let Ok(expression) = Expr::compile(&expression) {
        let _ = expression.evaluate(&environment);
    }
});
