#![cfg(all(feature = "code", feature = "testing"))]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var_os as EnvVarOs;
use std::fs::write as FsWrite;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout as TimeTimeout;

use flektor_contracts::domain::context::ProductScope;
use flektor_runtime::local::settle::Settle;
use flektor_sdk::code::host::{
    CodeEntrypointFuture, CodeWorkerAdapter, CodeWorkerRegistry, CodeWorkflowDefinition,
    workflow_extension,
};
use flektor_sdk::code::runtime::{CodeContext, CodeError};
use flektor_sdk::runtime::FlektorRuntime;
use serde_json::{Value, json};

struct NativeCodeParity;

impl NativeCodeParity {
    fn run<'a>(context: &'a mut CodeContext, input: Value) -> CodeEntrypointFuture<'a> {
        Box::pin(async move {
            if let Some(duration) = input.get("sleepMs").and_then(Value::as_u64) {
                let timer = context.sleep(duration, Some("native-parity-timer"))?;
                context.resolve(&timer)?;
            }
            Ok::<_, CodeError>(json!({"value": input["value"], "profile": "code"}))
        })
    }

    async fn execute(runtime: &FlektorRuntime, input: Value) -> Value {
        let started = runtime
            .start_durable_versioned_with_options(
                "native-parity-code",
                Some("1.0.0"),
                input,
                json!({}),
                Default::default(),
            )
            .await
            .expect("start Code workflow");
        let execution = started.execution.expect("execution reference");
        let view = TimeTimeout(Duration::from_secs(10), async {
            loop {
                if let Some(view) = runtime.load_execution(&execution).await.expect("load")
                    && view.status.is_terminal()
                {
                    break view;
                }
                Settle::turns(1).await;
            }
        })
        .await
        .expect("Code workflow completes");
        let snapshot = serde_json::to_value(&view).expect("serialize execution view");
        let events = snapshot["timeline"]
            .as_array()
            .expect("execution timeline")
            .iter()
            .map(|event| {
                json!({
                    "kind": event["kind"],
                    "nodeId": event["node_id"],
                    "terminalStatus": event["terminal_status"],
                })
            })
            .collect::<Vec<_>>();
        json!({
            "status": snapshot["status"],
            "output": snapshot["nodes"]["__flektor_workflow_extension"]["output"],
            "journal": snapshot["workflowExtensionState"]["code"]["commands"]
                .as_array().cloned().unwrap_or_default(),
            "events": events,
        })
    }
}

#[tokio::test]
async fn native_code_fixtures_capture_terminal_results_journal_and_events() {
    // Arrange
    let definition = CodeWorkflowDefinition::builder("native-parity-code", "1.0.0")
        .entrypoint("run", NativeCodeParity::run)
        .expect("Code definition");
    let registration = CodeWorkerAdapter::from_descriptor(definition.descriptor().clone())
        .registration(ProductScope::default())
        .expect("Code registration");
    let mut workers = CodeWorkerRegistry::default();
    workers
        .register_workflow(definition)
        .expect("register worker");
    let mut runtime = FlektorRuntime::in_memory().expect("native runtime");
    runtime
        .mount_workflow_extension(workflow_extension(Arc::new(workers)).expect("Code extension"))
        .expect("mount Code");
    runtime
        .register_workflow(registration)
        .await
        .expect("register workflow");
    runtime.serve().expect("serve runtime");

    // Act
    let simple = NativeCodeParity::execute(&runtime, json!({"value": "parity"})).await;
    let timer = NativeCodeParity::execute(&runtime, json!({"value": "parity", "sleepMs": 1})).await;
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
    let artifacts = json!({"simple": simple, "timer": timer});

    // Assert
    for case in ["simple", "timer"] {
        assert_eq!(artifacts[case]["status"], "succeeded");
        assert_eq!(
            artifacts[case]["output"],
            json!({"value": "parity", "profile": "code"})
        );
        assert!(
            !artifacts[case]["events"]
                .as_array()
                .expect("events")
                .is_empty()
        );
    }
    assert_eq!(artifacts["simple"]["journal"], json!([]));
    let timer_journal = artifacts["timer"]["journal"].as_array().expect("journal");
    assert_eq!(timer_journal.len(), 1);
    assert_eq!(
        timer_journal[0]["command"],
        json!({
            "command": "sleep",
            "completion_id": 1,
            "duration_ms": 1,
            "name": "native-parity-timer"
        })
    );
    let kinds = artifacts["timer"]["events"]
        .as_array()
        .expect("events")
        .iter()
        .map(|event| event["kind"].as_str().expect("event kind"))
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        [
            "workflow_started",
            "node_started",
            "execution_suspended",
            "wait_woken",
            "node_started",
            "node_finished",
            "workflow_finished",
        ]
    );
    if let Some(path) = EnvVarOs("FLEKTOR_NATIVE_PARITY_OUTPUT") {
        FsWrite(
            path,
            serde_json::to_vec(&artifacts).expect("serialize artifacts"),
        )
        .expect("write native parity artifacts");
    }
}
