#![no_main]

use flektor_core::expressions::{Env, Expr};
use libfuzzer_sys::fuzz_target;
use serde_json::json;

const MAX_FUZZ_INPUT_BYTES: usize = 65_536;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_FUZZ_INPUT_BYTES {
        return;
    }
    let csv = String::from_utf8_lossy(data);
    let expression = json!({"$csvParse": [csv]});
    if let Ok(expression) = Expr::compile(&expression) {
        let _ = expression.evaluate(&Env::empty());
    }
});
