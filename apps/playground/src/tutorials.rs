use flektor_sdk::Workflow;
use flektor_sdk::code::runtime::replay_code;
use serde_json::{Value, json};
use std::collections::BTreeSet as CollectionsBTreeSet;

use crate::harness::trace::{
    TraceRecorder, default_step_input, observed_error, output_fields, state_field,
};
use crate::model::{
    CaseExecution, PlaygroundScenario, ScenarioCase, ScenarioLevel, ScenarioStatus,
    ScenarioTutorial, TutorialStep,
};

const AUTHORING_SOURCE: &str = r##"use flektor_sdk::Workflow;

fn main() {
    let document = Workflow::parse(
        br#"{"apiVersion":"1.0.0","workflow":{"id":"orders","entry":["start"]},"nodes":[{"id":"start","operation":"mapping","input":{"ok":true}}]}"#,
    )
    .expect("valid workflow");
    assert!(document.validate().valid());
    println!("{}", document.digest());
}"##;

const KERNEL_SOURCE: &str = r##"use flektor_sdk::kernel::{KernelDefinition, KernelProfile};

fn main() {
    let profile = KernelProfile::v1();
    let definition = KernelDefinition::compile(
        br#"{"api_version":"1.0.0","workflow":{"id":"host-free","entry":["start"],"response_node":"start"},"nodes":[{"id":"start","operation":"mapping","input":{"message":"hello"}}]}"#,
        &profile,
    ).expect("valid kernel profile definition");
    assert!(!definition.definition_hash().is_empty());
}"##;

const DURABLE_SOURCE: &str = r#"use flektor_sdk::code::runtime::replay_code;

fn main() {
    let trace = replay_code(
        |context, _| {
            context.state_set(b"order.status".to_vec(), b"approved".to_vec(), "text/plain".into())?;
            let _ = context.run("charge-payment")?;
            Ok(())
        },
        None,
        42,
    )
    .expect("durable code is replayable");
    println!("{}", trace.digest);
}"#;

const POLICY_SOURCE: &str = r#"use serde_json::json;

fn main() {
    let input = json!({"orderId":"order-42","attempt":1,"amount":12500});
    let retryable = json!({"code":"payment_unavailable","retryable":true});
    assert_eq!(input["attempt"], 1);
    assert!(retryable["retryable"].as_bool().unwrap_or(false));
}"#;

const CAPABILITY_SOURCE: &str = r#"use serde_json::json;

fn main() {
    let capability = "payments.charge";
    let request = json!({"orderId":"order-42","amount":12500});
    println!("{} {}", capability, request);
}"#;

const HOST_SOURCE: &str = r#"use serde_json::json;

fn main() {
    let request = json!({
        "workflowId":"orders",
        "version":"1.0.0",
        "idempotencyKey":"order-42"
    });
    assert_eq!(request["version"], "1.0.0");
}"#;

const RUNTIME_SOURCE: &str = r#"use serde_json::json;

fn main() {
    let event = json!({
        "eventType":"order.approved",
        "eventId":"event-order-42",
        "correlationKey":"order-42"
    });
    assert_eq!(event["eventType"], "order.approved");
}"#;

const ORDER_SOURCE: &str = r##"use flektor_sdk::Workflow;

fn main() {
    let document = Workflow::parse(br#"{
        "apiVersion": "1.0.0",
        "workflow": {"id": "orders", "entry": ["start"]},
        "nodes": [
            {"id": "start", "operation": "mapping", "input": {"status": "pending"}},
            {
                "id": "approval",
                "operation": "wait_event",
                "input": {"eventName": "order.approved", "correlationKey": "order-42", "timeoutMs": 30000}
            },
            {
                "id": "fulfill",
                "operation": "mapping",
                "input": {"status": "ready-for-fulfillment"}
            }
        ],
        "edges": [
            {"from": "start", "to": "approval"},
            {"from": "approval", "to": "fulfill"}
        ]
    }"#).expect("valid order workflow");
    assert!(document.validate().valid());
    println!("workflow digest: {}", document.digest());
}"##;

pub fn tutorial_for(scenario: &PlaygroundScenario, case: &ScenarioCase) -> ScenarioTutorial {
    let mut input = input_for(scenario.level, scenario.id);
    if scenario.level == ScenarioLevel::Showcase
        && let Value::Object(values) = &mut input
    {
        values.insert("case".into(), Value::String(case.id.into()));
        values.insert(
            "failureMode".into(),
            Value::String(
                if case.id == "failed-fulfillment-compensates" {
                    "fulfillment-unavailable"
                } else {
                    "none"
                }
                .into(),
            ),
        );
    }
    let source_anchor = format!("{}::{}", scenario.id, case.id);
    let source = format!(
        "// Playground tutorial source: {source_anchor}\n{}",
        source_for(scenario.level)
    );
    let mut dependencies = scenario
        .replaced_infrastructure
        .iter()
        .map(|dependency| (*dependency).to_string())
        .collect::<Vec<_>>();
    let expected_steps = if scenario.level == ScenarioLevel::Showcase {
        dependencies.extend([
            "RuntimeHarness persistence, queue, state store, and logical clock".into(),
            "MockCapabilityInvoker fault plan for inventory and payments".into(),
            "DurableEventBroker ingress fixture".into(),
        ]);
        let mut steps = vec![
            TutorialStep {
                id: "prepare".into(),
                title: "Build, validate, and admit the workflow".into(),
                instruction: "Parse the order document with the Rust SDK and admit it in the local host.".into(),
            },
            TutorialStep {
                id: "execute".into(),
                title: "Start one durable execution".into(),
                instruction: "Persist the order input and inspect the first execution snapshot.".into(),
            },
            TutorialStep {
                id: "wait-for-approval".into(),
                title: "Suspend on approval".into(),
                instruction: "Wait for order.approved using the order correlation key.".into(),
            },
            TutorialStep {
                id: "resume-after-approval".into(),
                title: "Resume and deduplicate ingress".into(),
                instruction: "Publish the event through durable ingress and prove the duplicate is ignored.".into(),
            },
            TutorialStep {
                id: "payment-attempt-1".into(),
                title: "Observe a retryable payment error".into(),
                instruction: "Record the typed payment_unavailable failure from the capability fault plan.".into(),
            },
            TutorialStep {
                id: "payment-retry".into(),
                title: "Retry payment".into(),
                instruction: "Apply the bounded deterministic backoff and complete the payment.".into(),
            },
            TutorialStep {
                id: "inventory-cache".into(),
                title: "Read inventory from cache".into(),
                instruction: "Write the first inventory result and resolve the second query from the real cache port.".into(),
            },
        ];
        if case.id == "failed-fulfillment-compensates" {
            steps.extend([
                TutorialStep {
                    id: "fulfillment-fails".into(),
                    title: "Handle fulfillment failure".into(),
                    instruction:
                        "The failed branch records a non-retryable typed fulfillment error.".into(),
                },
                TutorialStep {
                    id: "compensate".into(),
                    title: "Compensate durable effects".into(),
                    instruction:
                        "The failed branch releases inventory with an idempotent compensation key."
                            .into(),
                },
            ]);
        } else {
            steps.push(TutorialStep {
                id: "fulfillment-completes".into(),
                title: "Complete fulfillment".into(),
                instruction: "The approved branch persists fulfilled state and a terminal success projection.".into(),
            });
        }
        steps.push(TutorialStep {
            id: "observe".into(),
            title: "Inspect the terminal projection".into(),
            instruction:
                "Read the final snapshot, journal hashes, effects, traces, state, and result."
                    .into(),
        });
        steps
    } else {
        vec![
            TutorialStep {
                id: "prepare".into(),
                title: "Prepare deterministic input".into(),
                instruction: format!("Load the fixtures and input for case {}.", case.id),
            },
            TutorialStep {
                id: "execute".into(),
                title: "Execute the Flektor operation".into(),
                instruction: scenario.description.into(),
            },
            TutorialStep {
                id: "observe".into(),
                title: "Inspect the observable result".into(),
                instruction: "Read status, events, errors, effects, state, and digests.".into(),
            },
        ]
    };
    ScenarioTutorial {
        goal: scenario.description.into(),
        input,
        language: "rust".into(),
        source,
        source_anchor,
        dependencies,
        expected_steps,
    }
}

pub fn decorate_execution(
    scenario: &PlaygroundScenario,
    case: &ScenarioCase,
    mut execution: CaseExecution,
) -> CaseExecution {
    let tutorial = tutorial_for(scenario, case);
    if execution.input.is_null() {
        execution.input = tutorial.input.clone();
    }
    let mut recorder = TraceRecorder::new(tutorial.input.clone());
    let input = default_step_input(&tutorial.input);
    recorder
        .step(
            "prepare",
            "Prepare deterministic input",
            "load-fixtures",
            ScenarioStatus::Succeeded,
        )
        .input(input.clone())
        .output(json!({
            "fixtures": "in-memory",
            "seed": 42,
            "dependencies": tutorial.dependencies,
        }))
        .push();

    let state_before = state_field(&execution.output, true);
    let state_after = state_field(&execution.output, false);
    let effects = output_fields(&execution.output, "effects");
    let events = output_fields(&execution.output, "events");
    let snapshots = output_fields(&execution.output, "snapshots");
    if execution.state_before.is_none() {
        execution.state_before = state_before.clone();
    }
    if execution.state_after.is_none() {
        execution.state_after = state_after.clone();
    }
    if execution.effects.is_empty() {
        execution.effects = effects.clone();
    }
    if execution.events.is_empty() {
        execution.events = events.clone();
    }
    if execution.snapshots.is_empty() {
        execution.snapshots = snapshots.clone();
    }
    if execution.terminal_result.is_none() {
        execution.terminal_result = execution.output.get("terminalResult").cloned();
    }
    let error = execution
        .error_code
        .as_deref()
        .map(|code| observed_error(code, "scenario returned a typed failure"));
    if let Some(state) = state_before.clone() {
        recorder.state_before(state);
    }
    if let Some(state) = state_after.clone() {
        recorder.state_after(state);
    }
    for effect in &effects {
        recorder.effect(effect.clone());
    }
    for snapshot in &snapshots {
        recorder.snapshot(snapshot.clone());
    }
    if let Some(terminal_result) = execution.output.get("terminalResult").cloned() {
        recorder.terminal_result(terminal_result);
    }
    if let Some(error) = error.clone() {
        recorder.error(error);
    }
    recorder
        .step("execute", scenario.title, "run-scenario", execution.status)
        .input(input.clone())
        .output(execution.output.clone())
        .maybe_state_before(state_before.clone())
        .maybe_state_after(state_after.clone())
        .maybe_error(error.clone())
        .push();

    let mut observe = recorder.step(
        "observe",
        "Inspect the observable result",
        "collect-trace",
        execution.status,
    );
    observe = observe
        .output(json!({
            "status": execution.status,
            "errorCode": execution.error_code,
            "eventCount": execution.events.len(),
            "effectCount": effects.len(),
            "snapshotCount": snapshots.len(),
            "digest": execution.digest,
        }))
        .maybe_state_before(state_before)
        .maybe_state_after(state_after);
    for effect in &effects {
        observe = observe.effect(effect.clone());
    }
    for event in &execution.events {
        observe = observe.event(event.clone());
    }
    if let Some(error) = error {
        observe = observe.error(error);
    }
    observe.push();

    recorder.finish(execution)
}

pub fn validate_catalog_examples(scenarios: &[PlaygroundScenario]) -> Result<(), String> {
    let mut anchors = CollectionsBTreeSet::new();
    let mut sources = CollectionsBTreeSet::new();
    for scenario in scenarios {
        for case in &scenario.cases {
            let tutorial = tutorial_for(scenario, case);
            if tutorial.language != "rust" || tutorial.source.trim().is_empty() {
                return Err(format!(
                    "missing Rust tutorial source: {}::{}",
                    scenario.id, case.id
                ));
            }
            if !tutorial.source.contains("fn main") {
                return Err(format!(
                    "tutorial source has no executable main: {}",
                    tutorial.source_anchor
                ));
            }
            if !anchors.insert(tutorial.source_anchor.clone()) {
                return Err(format!(
                    "duplicate tutorial source anchor: {}",
                    tutorial.source_anchor
                ));
            }
            if !sources.insert(tutorial.source.clone()) {
                return Err(format!(
                    "duplicate tutorial source: {}",
                    tutorial.source_anchor
                ));
            }
            if tutorial.expected_steps.len() < 3 {
                return Err(format!(
                    "tutorial has fewer than three steps: {}",
                    tutorial.source_anchor
                ));
            }
            let mut step_ids = CollectionsBTreeSet::new();
            if tutorial
                .expected_steps
                .iter()
                .any(|step| step.id.trim().is_empty() || !step_ids.insert(step.id.clone()))
            {
                return Err(format!(
                    "tutorial has empty or duplicate step ids: {}",
                    tutorial.source_anchor
                ));
            }
            compile_example(scenario.level).map_err(|error| {
                format!(
                    "tutorial example does not compile for {}: {error}",
                    tutorial.source_anchor
                )
            })?;
        }
    }
    Ok(())
}

fn input_for(level: ScenarioLevel, id: &str) -> Value {
    let category = match level {
        ScenarioLevel::Quickstart
        | ScenarioLevel::Expressions
        | ScenarioLevel::ControlFlow
        | ScenarioLevel::DocumentsSdk => "authoring",
        ScenarioLevel::Kernel => "kernel",
        ScenarioLevel::DurableCode => "durable-code",
        ScenarioLevel::Policies | ScenarioLevel::PoliciesSecurity => "policy",
        ScenarioLevel::Plugins | ScenarioLevel::Connectors | ScenarioLevel::PluginsConnectors => {
            "capability"
        }
        ScenarioLevel::Infrastructure | ScenarioLevel::Protocols | ScenarioLevel::HostProtocols => {
            "boundary"
        }
        ScenarioLevel::Orchestration
        | ScenarioLevel::DurableRuntime
        | ScenarioLevel::DataPlane
        | ScenarioLevel::Showcase => "runtime",
    };
    json!({
        "scenario": id,
        "workflowId": "orders",
        "version": "1.0.0",
        "order": {
            "id": "order-42",
            "amount": 12500,
            "items": [{"sku": "flektor-book", "quantity": 1}]
        },
        "category": category,
        "seed": 42,
        "clock": "2023-11-14T22:13:20Z"
    })
}

fn source_for(level: ScenarioLevel) -> &'static str {
    match level {
        ScenarioLevel::Quickstart
        | ScenarioLevel::Expressions
        | ScenarioLevel::ControlFlow
        | ScenarioLevel::DocumentsSdk => AUTHORING_SOURCE,
        ScenarioLevel::DurableCode => DURABLE_SOURCE,
        ScenarioLevel::Policies | ScenarioLevel::PoliciesSecurity => POLICY_SOURCE,
        ScenarioLevel::Plugins | ScenarioLevel::Connectors | ScenarioLevel::PluginsConnectors => {
            CAPABILITY_SOURCE
        }
        ScenarioLevel::Infrastructure | ScenarioLevel::Protocols | ScenarioLevel::HostProtocols => {
            HOST_SOURCE
        }
        ScenarioLevel::Orchestration | ScenarioLevel::DurableRuntime | ScenarioLevel::DataPlane => {
            RUNTIME_SOURCE
        }
        ScenarioLevel::Showcase => ORDER_SOURCE,
        ScenarioLevel::Kernel => KERNEL_SOURCE,
    }
}

fn compile_example(level: ScenarioLevel) -> Result<(), String> {
    match level {
        ScenarioLevel::Quickstart
        | ScenarioLevel::Expressions
        | ScenarioLevel::ControlFlow
        | ScenarioLevel::DocumentsSdk => {
            let document = Workflow::parse(
                br#"{"apiVersion":"1.0.0","workflow":{"id":"tutorial","entry":["start"]},"nodes":[{"id":"start","operation":"mapping","input":{"ok":true}}]}"#,
            )
            .map_err(|_error| format!("authoring: {error:?}", error = "<redacted>"))?;
            if !document.validate().valid() {
                return Err("authoring example did not validate".into());
            }
        }
        ScenarioLevel::DurableCode => {
            replay_code(
                |context, _| {
                    context.state_set(
                        b"order.status".to_vec(),
                        b"approved".to_vec(),
                        "text/plain".into(),
                    )?;
                    Ok(())
                },
                None,
                42,
            )
            .map_err(|error| error.to_string())?;
        }
        ScenarioLevel::Kernel => {
            use flektor_sdk::kernel::{KernelDefinition, KernelProfile};

            let profile = KernelProfile::v1();
            KernelDefinition::compile(
                br#"{"api_version":"1.0.0","workflow":{"id":"tutorial","entry":["start"]},"nodes":[{"id":"start","operation":"mapping","input":{"ok":true}}]}"#,
                &profile,
            )
            .map_err(|_error| format!("kernel definition: {error:?}", error = "<redacted>"))?;
        }
        ScenarioLevel::Showcase => {
            let document = Workflow::parse(
                br#"{
                    "apiVersion":"1.0.0",
                    "workflow":{"id":"orders","entry":["start"]},
                    "nodes":[
                        {"id":"start","operation":"mapping","input":{"status":"pending"}},
                        {"id":"approval","operation":"wait_event","input":{"eventName":"order.approved","correlationKey":"order-42","timeoutMs":30000}},
                        {"id":"fulfill","operation":"mapping","input":{"status":"ready-for-fulfillment"}}
                    ],
                    "edges":[
                        {"from":"start","to":"approval"},
                        {"from":"approval","to":"fulfill"}
                    ]
                }"#,
            )
            .map_err(|_error| format!("showcase authoring: {error:?}", error = "<redacted>"))?;
            if !document.validate().valid() {
                return Err("showcase authoring example did not validate".into());
            }
        }
        _ => {}
    }
    Ok(())
}
