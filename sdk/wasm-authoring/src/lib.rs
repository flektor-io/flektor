use flektor_decision_table::{
    DECISION_TABLE_MAX_ASSET_BYTES, analyze_decision_table_coverage as analyze_coverage,
};
use flektor_sdk::authoring::{
    ComparisonRequestOptions, compare_definitions as compare_authoring_definitions,
};
use serde_json::{Value, json};
use wasm_bindgen::prelude::wasm_bindgen;

mod utilities;

pub use utilities::{
    emit_yaml, parse_yaml_strict, sha256_hex, validate_authoring_document,
    validate_authoring_semantic, validate_authoring_semantic_with_options, validate_json_schema,
};

const MAX_COMPARISON_OPTIONS_BYTES: usize = 1024 * 1024;

#[wasm_bindgen]
pub fn compare_definitions(base_json: &str, target_json: &str, options_json: &str) -> String {
    if options_json.len() > MAX_COMPARISON_OPTIONS_BYTES {
        return utility_error(
            "RESOURCE_LIMIT_EXCEEDED",
            "Workflow comparison options exceed the configured size limit",
        );
    }
    let options = if options_json.is_empty() {
        ComparisonRequestOptions::default()
    } else {
        match serde_json::from_str::<ComparisonRequestOptions>(options_json) {
            Ok(options) => options,
            Err(_) => {
                return utility_error("INVALID_INPUT", "Workflow comparison options are invalid");
            }
        }
    };
    match compare_authoring_definitions(base_json, target_json, &options) {
        Ok(comparison) => match serde_json::to_value(comparison) {
            Ok(value) => utility_success(&value),
            Err(_) => utility_error(
                "SERIALIZATION_FAILED",
                "Workflow comparison result could not be serialized",
            ),
        },
        Err(error) => utility_error(error.code(), error.message()),
    }
}

#[wasm_bindgen]
pub fn analyze_decision_table_coverage(asset_json: &str) -> String {
    if asset_json.len() > DECISION_TABLE_MAX_ASSET_BYTES {
        return utility_error(
            "RESOURCE_LIMIT_EXCEEDED",
            "Decision table asset exceeds the configured size limit",
        );
    }
    let asset = match serde_json::from_str::<Value>(asset_json) {
        Ok(asset) => asset,
        Err(_) => return utility_error("INVALID_ASSET", "Decision table asset is invalid"),
    };
    match analyze_coverage(&asset) {
        Ok(report) => match serde_json::to_value(report) {
            Ok(value) => utility_success(&value),
            Err(_) => utility_error(
                "SERIALIZATION_FAILED",
                "Decision table coverage report could not be serialized",
            ),
        },
        Err(_) => utility_error("INVALID_ASSET", "Decision table asset is invalid"),
    }
}

fn utility_success(value: &Value) -> String {
    serde_json::to_string(&json!({
        "contractVersion": "1.0.0",
        "ok": true,
        "value": value,
    }))
    .unwrap_or_else(|_| {
        "{\"contractVersion\":\"1.0.0\",\"ok\":false,\"error\":{\"code\":\"SERIALIZATION_FAILED\",\"message\":\"WASM utility response serialization failed\"}}".into()
    })
}

fn utility_error(code: &str, message: &str) -> String {
    serde_json::to_string(&json!({
        "contractVersion": "1.0.0",
        "ok": false,
        "error": { "code": code, "message": message },
    }))
    .unwrap_or_else(|_| {
        "{\"contractVersion\":\"1.0.0\",\"ok\":false,\"error\":{\"code\":\"SERIALIZATION_FAILED\",\"message\":\"WASM utility response serialization failed\"}}".into()
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{
        MAX_COMPARISON_OPTIONS_BYTES, analyze_decision_table_coverage, compare_definitions,
    };
    use flektor_decision_table::DECISION_TABLE_MAX_ASSET_BYTES;

    #[test]
    fn wasm_coverage_utility_matches_every_shared_case() {
        let corpus: Value = serde_json::from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/decision-table-coverage.json"
        ))
        .expect("decision table coverage fixture");
        let cases = corpus["cases"].as_array().expect("coverage cases");

        for case in cases {
            let id = case["id"].as_str().expect("case ID");
            let asset = case["asset"].to_string();
            let response: Value = serde_json::from_str(&analyze_decision_table_coverage(&asset))
                .expect("utility response");
            assert_eq!(response["ok"], true, "case {id}");
            let report = &response["value"];
            let mut actual_codes = report["findings"]
                .as_array()
                .expect("findings")
                .iter()
                .map(|finding| finding["code"].as_str().expect("finding code"))
                .collect::<Vec<_>>();
            actual_codes.sort_unstable();
            let mut expected_codes = case["expectedCodes"]
                .as_array()
                .expect("expected codes")
                .iter()
                .map(|code| code.as_str().expect("expected code"))
                .collect::<Vec<_>>();
            expected_codes.sort_unstable();
            assert_eq!(actual_codes, expected_codes, "case {id}");
            assert_eq!(report["truncated"], case["truncated"], "case {id}");

            if let Some(expected_rule_ids) = case["overlapRuleIds"].as_array() {
                let overlap = report["findings"]
                    .as_array()
                    .expect("findings")
                    .iter()
                    .find(|finding| finding["code"] == "decision_table_overlap")
                    .expect("overlap finding");
                let mut actual_rule_ids = overlap["ruleIds"]
                    .as_array()
                    .expect("overlap rule IDs")
                    .iter()
                    .map(|rule_id| rule_id.as_str().expect("rule ID"))
                    .collect::<Vec<_>>();
                actual_rule_ids.sort_unstable();
                let mut expected_rule_ids = expected_rule_ids
                    .iter()
                    .map(|rule_id| rule_id.as_str().expect("expected rule ID"))
                    .collect::<Vec<_>>();
                expected_rule_ids.sort_unstable();
                assert_eq!(actual_rule_ids, expected_rule_ids, "case {id}");
            }
        }
        assert_eq!(cases.len(), 3);
    }

    #[test]
    fn invalid_asset_errors_do_not_echo_asset_values() {
        let marker = "PRIVATE_RULE_VALUE_721";
        let response = analyze_decision_table_coverage(&format!("{{\"secret\":\"{marker}\""));
        let response: Value = serde_json::from_str(&response).expect("error envelope");
        assert_eq!(response["ok"], false);
        assert_eq!(response["error"]["code"], "INVALID_ASSET");
        assert!(!response.to_string().contains(marker));
    }

    #[test]
    fn coverage_reports_do_not_include_condition_values() {
        let marker = "PRIVATE_RULE_VALUE_721";
        let asset = json!({
            "format": "flektor.decision-table/v1",
            "inputs": [{"name": "value", "type": "string"}],
            "outputs": [{"name": "decision", "type": "string"}],
            "rules": [{
                "id": "sensitive-rule",
                "when": {"value": {"eq": marker}},
                "then": {"decision": "review"}
            }]
        });
        let response = analyze_decision_table_coverage(&asset.to_string());
        assert!(!response.contains(marker));
    }

    #[test]
    fn oversized_assets_are_rejected_before_analysis() {
        let oversized = format!("\"{}\"", "x".repeat(DECISION_TABLE_MAX_ASSET_BYTES));
        let response: Value = serde_json::from_str(&analyze_decision_table_coverage(&oversized))
            .expect("error envelope");
        assert_eq!(response["ok"], false);
        assert_eq!(response["error"]["code"], "RESOURCE_LIMIT_EXCEEDED");
        assert!(!response.to_string().contains(&oversized));
    }

    #[test]
    fn utility_envelope_is_versioned() {
        let response: Value =
            serde_json::from_str(&analyze_decision_table_coverage(&json!({}).to_string()))
                .expect("utility envelope");
        assert_eq!(response["contractVersion"], "1.0.0");
    }

    #[test]
    fn wasm_comparison_utility_matches_every_shared_case() {
        let corpus: Value = serde_json::from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/authoring-definition-diff.json"
        ))
        .expect("definition comparison corpus");
        let cases = corpus["cases"].as_array().expect("comparison cases");
        assert_eq!(cases.len(), 13);

        for case in cases {
            let id = case["id"].as_str().expect("case ID");
            let response: Value = serde_json::from_str(&compare_definitions(
                &case["base"].to_string(),
                &case["target"].to_string(),
                &case["options"].to_string(),
            ))
            .expect("utility response");
            assert_eq!(response["ok"], true, "case {id}");
            assert_eq!(response["value"], case["expected"], "case {id}");
            assert_eq!(response["contractVersion"], "1.0.0");
        }
    }

    #[test]
    fn comparison_errors_are_stable_bounded_and_value_free() {
        let base = r#"{"apiVersion":"1.0.0","workflow":{"id":"private-a","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping"}]}"#;
        let target = r#"{"apiVersion":"1.0.0","workflow":{"id":"private-b","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping"}]}"#;
        let mismatch: Value = serde_json::from_str(&compare_definitions(base, target, ""))
            .expect("mismatch response");
        assert_eq!(mismatch["ok"], false);
        assert_eq!(mismatch["error"]["code"], "WORKFLOW_ID_MISMATCH");
        assert!(!mismatch.to_string().contains("private-"));

        let invalid_options: Value = serde_json::from_str(&compare_definitions(base, base, "{"))
            .expect("invalid options response");
        assert_eq!(invalid_options["error"]["code"], "INVALID_INPUT");

        let oversized = " ".repeat(MAX_COMPARISON_OPTIONS_BYTES + 1);
        let oversized_options: Value =
            serde_json::from_str(&compare_definitions(base, base, &oversized))
                .expect("oversized options response");
        assert_eq!(
            oversized_options["error"]["code"],
            "RESOURCE_LIMIT_EXCEEDED"
        );
    }
}
