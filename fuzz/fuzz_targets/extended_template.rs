#![no_main]

use flektor_core::expressions::{Env, Expr};
use libfuzzer_sys::fuzz_target;
use serde_json::json;

const MAX_FUZZ_INPUT_BYTES: usize = 65_536;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_FUZZ_INPUT_BYTES {
        return;
    }
    let template = String::from_utf8_lossy(data);
    let expression = json!({
        "$template": {
            "template": template,
            "values": {"value": "bounded"},
            "defaults": {"missing": "fallback"},
            "escape": "json"
        }
    });
    if let Ok(expression) = Expr::compile(&expression) {
        let _ = expression.evaluate(&Env::empty());
    }
});
