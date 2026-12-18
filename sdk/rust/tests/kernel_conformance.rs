#![expect(
    clippy::expect_used,
    reason = "Conformance fixture helpers use expect messages to identify malformed shared cases."
)]

use chrono::{DateTime, TimeZone, Utc};
use flektor_sdk::Workflow;
use flektor_sdk::testing::{Handler, TestSession};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

const FIXTURE: &str = include_str!("../../../contracts/1.0.0/fixtures/kernel/kernel-v1.json");
const LOOKUP: &str = "APP.CONFORMANCE:LOOKUP";
const LEFT: &str = "APP.CONFORMANCE:LEFT";
const RIGHT: &str = "APP.CONFORMANCE:RIGHT";

#[tokio::test]
async fn test_session_runs_the_shared_kernel_conformance_corpus() {
    let fixture: Value = serde_json::from_str(FIXTURE).expect("kernel conformance fixture");
    let cases = fixture["sharedCases"]
        .as_array()
        .expect("shared conformance cases");
    assert_eq!(cases.len(), 73);

    let replies = cases
        .iter()
        .flat_map(handler_replies_for_case)
        .collect::<Vec<_>>();
    let handler = Handler::sequence(replies);
    let session = TestSession::builder()
        .handler(LOOKUP, handler.clone())
        .handler(LEFT, handler.clone())
        .handler(RIGHT, handler.clone())
        .expression_function("app.double", "1", 1, |args| {
            let value = args
                .first()
                .and_then(Value::as_i64)
                .expect("app.double receives an integer");
            Ok(json!(value * 2))
        })
        .build()
        .await
        .expect("test session");
    let initial_time = timestamp(fixture["initialTime"].as_str().expect("initial time"));
    let clock_origin = Utc
        .with_ymd_and_hms(2023, 11, 14, 22, 13, 20)
        .single()
        .expect("manual clock origin");
    let elapsed = (initial_time - clock_origin)
        .to_std()
        .expect("fixture time follows the test clock origin");
    session
        .clock()
        .advance(elapsed)
        .await
        .expect("set fixture time");

    let mut delivery_offset = 0;
    for case in cases {
        let id = case["id"].as_str().expect("case id");
        let source = serde_json::to_string(&host_authoring_document(&case["document"]))
            .expect("workflow JSON");
        let workflow = Workflow::from_json(&source)
            .unwrap_or_else(|error| panic!("{id}: workflow parsing failed: {error:#?}"));
        let registration = session
            .register(workflow)
            .await
            .unwrap_or_else(|error| panic!("{id}: workflow registration failed: {error}"));
        let input = case["input"]
            .as_object()
            .unwrap_or_else(|| panic!("{id}: Host input must be a JSON object"))
            .clone();
        let execution = session
            .start(&registration, input)
            .await
            .unwrap_or_else(|error| panic!("{id}: execution start failed: {error}"));
        session
            .run_until_idle()
            .await
            .unwrap_or_else(|error| panic!("{id}: execution failed: {error}"));
        let result = execution
            .result()
            .await
            .unwrap_or_else(|error| panic!("{id}: terminal result unavailable: {error}"));

        assert_eq!(
            result.status.as_str(),
            case["expected"]["status"]
                .as_str()
                .expect("expected status"),
            "{id}: terminal status; trace={:#?}",
            result.trace
        );
        assert_eq!(
            result.output.unwrap_or(Value::Null),
            case["expected"]["output"],
            "{id}: terminal output"
        );
        let statuses = result
            .trace
            .nodes
            .iter()
            .map(|node| (node.node_id.clone(), Value::String(node.status.clone())))
            .collect::<Map<_, _>>();
        assert_eq!(
            Value::Object(statuses),
            case["expected"]["nodeStatuses"],
            "{id}: node states"
        );

        let expected_calls = case["expected"]["calls"]
            .as_array()
            .expect("expected calls");
        let deliveries = handler.deliveries();
        let actual_calls = deliveries.get(delivery_offset..).unwrap_or_default();
        assert_eq!(actual_calls.len(), expected_calls.len(), "{id}: calls");
        let result_by_node = case["waves"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|wave| wave["completions"].as_array().into_iter().flatten())
            .map(|completion| {
                (
                    completion["nodeId"]
                        .as_str()
                        .expect("completion node")
                        .to_owned(),
                    completion["result"].clone(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        for (call, delivery) in expected_calls.iter().zip(actual_calls) {
            assert_eq!(delivery.node_id, call["nodeId"], "{id}: call node");
            assert_eq!(
                Value::Object(delivery.input.clone()),
                call["input"],
                "{id}: resolved input"
            );
            assert_eq!(
                delivery.attempt,
                call["attempt"].as_i64().expect("attempt"),
                "{id}: attempt"
            );
            let expected_result = &result_by_node[delivery.node_id.as_str()];
            match expected_result["status"].as_str().expect("result status") {
                "success" => {
                    assert_eq!(
                        Value::Object(delivery.output.clone().expect("handler output")),
                        expected_result["value"],
                        "{id}: handler result"
                    );
                    assert_eq!(delivery.error_code, None, "{id}: no handler error");
                }
                "failure" => {
                    assert_eq!(delivery.output, None, "{id}: no failure output");
                    assert_eq!(
                        delivery.error_code.as_deref(),
                        expected_result["code"].as_str(),
                        "{id}: stable handler error"
                    );
                }
                status => panic!("{id}: unknown handler result {status}"),
            }
        }
        delivery_offset = deliveries.len();
    }
    assert_eq!(delivery_offset, handler.deliveries().len());
}

fn handler_replies_for_case(case: &Value) -> Vec<Handler> {
    let results = case["waves"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|wave| wave["completions"].as_array().into_iter().flatten())
        .map(|completion| {
            (
                completion["nodeId"]
                    .as_str()
                    .expect("completion node")
                    .to_owned(),
                completion["result"].clone(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    case["waves"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|wave| wave["calls"].as_array().into_iter().flatten())
        .map(|call| {
            let node_id = call["nodeId"].as_str().expect("call node");
            match results[node_id]["status"].as_str().expect("result status") {
                "success" => Handler::output(results[node_id]["value"].clone()),
                "failure" => Handler::fail(
                    results[node_id]["code"]
                        .as_str()
                        .expect("failure code")
                        .to_owned(),
                ),
                status => panic!("unknown handler result {status}"),
            }
        })
        .collect()
}

fn timestamp(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .expect("RFC3339 timestamp")
        .with_timezone(&Utc)
}

fn host_authoring_document(document: &Value) -> Value {
    let mut document = document.clone();
    let root = document.as_object_mut().expect("workflow document object");
    if let Some(api_version) = root.remove("api_version") {
        root.insert("apiVersion".into(), api_version);
    }
    let workflow = root
        .get_mut("workflow")
        .and_then(Value::as_object_mut)
        .expect("workflow header");
    for (domain_name, authoring_name) in [
        ("response_node", "responseNode"),
        ("completion_policy", "completionPolicy"),
        ("input_schema", "inputSchema"),
        ("output_schema", "outputSchema"),
        ("event_schema", "eventSchema"),
        ("retry_profiles", "retryProfiles"),
    ] {
        if let Some(value) = workflow.remove(domain_name) {
            workflow.insert(authoring_name.into(), value);
        }
    }
    for node in root
        .get_mut("nodes")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if let Some(policies) = node
            .as_object_mut()
            .and_then(|node| node.remove("policies"))
            .and_then(|policies| policies.as_object().cloned())
        {
            let node = node.as_object_mut().expect("node object");
            for (domain_name, authoring_name) in
                [("on_failure", "onFailure"), ("on_skip", "onSkip")]
            {
                if let Some(value) = policies.get(domain_name) {
                    node.insert(authoring_name.into(), value.clone());
                }
            }
        }
    }
    document
}
