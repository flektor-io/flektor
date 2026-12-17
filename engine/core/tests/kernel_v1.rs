#![expect(
    clippy::expect_used,
    reason = "Conformance fixture helpers use expect messages to identify malformed shared cases."
)]

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use flektor_core::kernel::{
    CallResult, EffectClass, EffectDeclaration, FunctionFailure, KernelDefinition, KernelError,
    KernelFailure, KernelProfile, KernelRun, KernelStep, NodeStatus, OperatorDescriptor,
    PendingCall, RunOptions,
};
use serde_json::{Value, json};

const FIXTURE: &str = include_str!("../../../contracts/1.0.0/fixtures/kernel/kernel-v1.json");
const TIME: &str = "2026-12-05T00:00:00.000Z";

#[test]
fn kernel_v1_runs_the_shared_conformance_corpus() {
    let fixture: Value = serde_json::from_str(FIXTURE).expect("kernel conformance fixture");
    let initial_time = timestamp(fixture["initialTime"].as_str().expect("initial time"));
    let cases = fixture["sharedCases"].as_array().expect("shared cases");
    assert_eq!(cases.len(), 73);

    for case in cases {
        run_shared_case(case, initial_time);
    }
}

#[test]
fn kernel_v1_rejects_unsupported_inputs_and_exhausted_limits() {
    let fixture: Value = serde_json::from_str(FIXTURE).expect("kernel conformance fixture");
    let initial_time = timestamp(fixture["initialTime"].as_str().expect("initial time"));
    let cases = fixture["kernelOnlyCases"]
        .as_array()
        .expect("kernel-only cases");
    assert_eq!(cases.len(), 6);

    for case in cases {
        run_kernel_only_case(case, initial_time);
    }
}

#[test]
fn kernel_application_functions_validate_and_preserve_stable_failures() {
    let profile = KernelProfile::v1()
        .with_function("app.double", "1", 1, |args| Ok(args[0].clone()))
        .expect("register app.double");
    let wrong_version = function_document("app.double", "2", 1, vec![json!(21)]);
    let wrong_version = serde_json::to_vec(&wrong_version).expect("workflow JSON");
    let error = match KernelDefinition::compile(&wrong_version, &profile) {
        Err(error) => error,
        Ok(_) => panic!("version mismatch must be rejected"),
    };
    assert_eq!(
        error.diagnostic_code(),
        "FLEKTOR.EXPR.FUNCTION_UNREGISTERED"
    );

    let wrong_arity = function_document("app.double", "1", 1, Vec::new());
    let wrong_arity = serde_json::to_vec(&wrong_arity).expect("workflow JSON");
    let error = match KernelDefinition::compile(&wrong_arity, &profile) {
        Err(error) => error,
        Ok(_) => panic!("call arity mismatch must be rejected"),
    };
    assert_eq!(error.diagnostic_code(), "FLEKTOR.EXPR.FUNCTION_ARITY");

    let failure_profile = KernelProfile::v1()
        .with_function("app.fail", "1", 0, |_| {
            Err(FunctionFailure::new("APP.TEST.FAILED"))
        })
        .expect("register app.fail");
    let failure_document = function_document("app.fail", "1", 0, Vec::new());
    let failure_document = serde_json::to_vec(&failure_document).expect("workflow JSON");
    let definition =
        KernelDefinition::compile(&failure_document, &failure_profile).expect("compile app.fail");
    let mut run = KernelRun::start(
        &definition,
        json!({}),
        RunOptions::new("kernel-function-failure", timestamp(TIME)),
    )
    .expect("start app.fail");
    let error = run.next().expect_err("function failure must fail the run");
    assert_eq!(error.diagnostic_code(), "APP.TEST.FAILED");
}

#[test]
fn kernel_application_function_results_obey_expression_byte_limits() {
    let profile = KernelProfile::v1()
        .with_function("app.large", "1", 0, |_| {
            Ok(Value::String("x".repeat(300 * 1024)))
        })
        .expect("register app.large");
    let document = function_document("app.large", "1", 0, Vec::new());
    let document = serde_json::to_vec(&document).expect("workflow JSON");
    let definition = KernelDefinition::compile(&document, &profile).expect("compile app.large");
    let mut run = KernelRun::start(
        &definition,
        json!({}),
        RunOptions::new("kernel-function-limit", timestamp(TIME)),
    )
    .expect("start app.large");

    assert!(
        run.next().is_err(),
        "oversized function result must be rejected"
    );
}

fn run_shared_case(case: &Value, initial_time: DateTime<Utc>) {
    let id = case["id"].as_str().expect("case id");
    let definition = compile(case, id);
    let options = RunOptions::new(format!("kernel-conformance-{id}"), initial_time);
    let mut run = KernelRun::start(&definition, case["input"].clone(), options)
        .unwrap_or_else(|error| panic!("{id}: start failed: {error}"));
    let waves = case["waves"].as_array().expect("completion waves");
    let mut wave_index = 0;

    let result = loop {
        match run
            .next()
            .unwrap_or_else(|error| panic!("{id}: next failed: {error}"))
        {
            KernelStep::Pending { calls } => {
                let wave = waves
                    .get(wave_index)
                    .unwrap_or_else(|| panic!("{id}: unexpected pending call wave"));
                let observed = calls.iter().map(call_json).collect::<Vec<_>>();
                assert_eq!(
                    observed,
                    wave["calls"]
                        .as_array()
                        .expect("expected call batch")
                        .clone(),
                    "{id}: emitted calls"
                );
                for event in wave["completions"]
                    .as_array()
                    .expect("ordered completion stimuli")
                {
                    let node_id = event["nodeId"].as_str().expect("completion node");
                    let call = calls
                        .iter()
                        .find(|call| call.node_id == node_id)
                        .unwrap_or_else(|| panic!("{id}: completion has no matching call"));
                    run.complete(
                        &call.call_id,
                        call_result(&event["result"]),
                        timestamp(event["at"].as_str().expect("completion time")),
                    )
                    .unwrap_or_else(|error| panic!("{id}: completion failed: {error}"));
                }
                wave_index += 1;
            }
            terminal => break terminal,
        }
    };

    assert_eq!(wave_index, waves.len(), "{id}: all stimuli consumed");
    assert_terminal(case, result);
    let inspection = run.inspect();
    assert_node_statuses(case, &inspection.nodes);
    if let Some(expected) = case["expected"]["functionCalls"].as_object() {
        let expected =
            serde_json::from_value(Value::Object(expected.clone())).expect("function call counts");
        assert_eq!(inspection.function_calls, expected, "{id}: function calls");
    }
}

fn run_kernel_only_case(case: &Value, initial_time: DateTime<Utc>) {
    let id = case["id"].as_str().expect("case id");
    let expected_code = case["expectedError"].as_str().expect("expected error");
    if case["action"] == "compile" {
        let error = match compile_result(case) {
            Ok(_) => panic!("{id}: unsupported definition was accepted"),
            Err(error) => error,
        };
        assert_eq!(error.code(), expected_code, "{id}: compile error");
        return;
    }

    let definition = compile(case, id);
    let mut options = RunOptions::new(format!("kernel-limit-{id}"), initial_time);
    let limit = case["limit"].as_u64().map(|value| value as usize);
    match case["action"].as_str().expect("case action") {
        "invalid-input" => {}
        "input-limit" => options.limits.max_input_bytes = limit.expect("input limit"),
        "output-limit" => options.limits.max_output_bytes = limit.expect("output limit"),
        "pending-limit" => options.limits.max_pending_calls = limit.expect("pending limit"),
        "step-limit" => options.limits.max_steps = limit.expect("step limit"),
        action => panic!("{id}: unknown case action {action}"),
    }
    let started = KernelRun::start(&definition, case["input"].clone(), options);
    match started {
        Err(error) => assert_eq!(error.code(), expected_code, "{id}: start error"),
        Ok(mut run) => {
            let error = run
                .next()
                .expect_err("configured limit must reject the run");
            assert_eq!(error.code(), expected_code, "{id}: run error");
        }
    }
}

fn compile(case: &Value, id: &str) -> KernelDefinition {
    compile_result(case).unwrap_or_else(|error| panic!("{id}: compile failed: {error}"))
}

fn compile_result(case: &Value) -> Result<KernelDefinition, KernelError> {
    let mut profile = KernelProfile::v1();
    for kind in case["operationCatalog"].as_array().into_iter().flatten() {
        let kind = kind.as_str().expect("operation name");
        profile = profile.with_operation(descriptor(kind));
    }
    for function in case["document"]["functions"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let name = function["name"].as_str().expect("function name");
        assert_eq!(name, "app.double", "unexpected conformance function");
        let version = function["version"].as_str().expect("function version");
        let args = function["args"].as_u64().expect("function arity") as u8;
        profile = profile.with_function(name, version, args, |values| {
            let value = values
                .first()
                .and_then(Value::as_i64)
                .expect("app.double receives an integer");
            Ok(json!(value * 2))
        })?;
    }
    let bytes = serde_json::to_vec(&case["document"]).expect("workflow JSON");
    KernelDefinition::compile(&bytes, &profile)
}

fn function_document(name: &str, version: &str, args: u8, call_args: Vec<Value>) -> Value {
    json!({
        "api_version": "1.0.0",
        "workflow": {
            "id": "kernel-function-test",
            "entry": ["map"],
            "response_node": "map"
        },
        "functions": [{"name": name, "version": version, "args": args}],
        "nodes": [{
            "id": "map",
            "operation": "mapping",
            "input": {
                "value": {"$call": {"fn": name, "args": call_args}}
            }
        }]
    })
}

fn descriptor(kind: &str) -> OperatorDescriptor {
    let schema = json!({"type": "object"})
        .as_object()
        .cloned()
        .expect("object schema");
    let graph_rules = json!({
        "role": "task",
        "inputs": {"min": 1, "max": 50},
        "outputs": {"succeeded": {"max": 50}, "failed": {"max": 50}},
        "allowedSources": ["*"],
        "allowedTargets": ["*"],
        "allowedEdgeKinds": ["trigger"],
        "canBeStart": false,
        "canBeTerminal": false
    })
    .as_object()
    .cloned()
    .expect("task graph rules");
    OperatorDescriptor {
        kind: kind.to_owned(),
        schema_version: 1,
        config_schema: schema.clone(),
        output_schema: schema,
        graph_rules,
        effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
        ..OperatorDescriptor::default()
    }
}

fn call_json(call: &PendingCall) -> Value {
    json!({
        "nodeId": call.node_id,
        "operation": call.operation,
        "input": call.input,
        "attempt": call.attempt,
    })
}

fn call_result(result: &Value) -> CallResult {
    match result["status"].as_str().expect("result status") {
        "success" => CallResult::Success(result["value"].clone()),
        "failure" => CallResult::Failure(KernelFailure::new(
            result["code"].as_str().expect("failure code"),
            result["retryable"].as_bool().expect("retryability"),
        )),
        status => panic!("unknown operation result {status}"),
    }
}

fn assert_terminal(case: &Value, result: KernelStep) {
    let id = case["id"].as_str().expect("case id");
    let actual = match result {
        KernelStep::Completed { status, output } => {
            json!({"status": status.as_str(), "output": output})
        }
        KernelStep::Failed { error } => json!({
            "status": "failed",
            "error": {"code": error.code, "retryable": error.retryable}
        }),
        KernelStep::Cancelled => json!({"status": "cancelled"}),
        KernelStep::Pending { .. } => panic!("{id}: run did not reach a terminal state"),
    };
    assert_eq!(
        actual["status"], case["expected"]["status"],
        "{id}: terminal status"
    );
    assert_eq!(actual["output"], case["expected"]["output"], "{id}: output");
}

fn assert_node_statuses(case: &Value, statuses: &BTreeMap<String, NodeStatus>) {
    let expected = &case["expected"]["nodeStatuses"];
    let actual = statuses
        .iter()
        .map(|(node, status)| (node.clone(), Value::String(status.as_str().to_owned())))
        .collect::<serde_json::Map<_, _>>();
    assert_eq!(
        Value::Object(actual),
        *expected,
        "{}: node states",
        case["id"]
    );
}

fn timestamp(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .expect("RFC3339 timestamp")
        .with_timezone(&Utc)
}
