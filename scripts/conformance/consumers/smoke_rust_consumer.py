#!/usr/bin/env python3
"""Run a public Rust SDK consumer outside the Flektor checkout."""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import subprocess
import tempfile
import time


CONSUMER = r'''use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use flektor_sdk::{
    ExecutionStatus, Flektor, HostOptions, Scope, SessionTransport,
    code::host::{CodeEntrypointFuture, CodeWorkerRegistry, CodeWorkflowDefinition},
    code::runtime::{CodeContext, CodeError},
    host::{HostBuilder, HostComposition},
    plugins::api::{
        EffectClass, EffectDeclaration, Invocation, OperatorDescriptor, OperatorError,
        OperatorHandler, OperatorOutput, OperatorRegistration, StaticConnectorPackage,
    },
    runtime::{FlektorRuntime, WorkflowSource},
    testing::WorkflowStatus,
};
use serde_json::{Value, json};

const OPERATOR_KIND: &str = "ACME.SMOKE:DOUBLE";

struct Double;

#[async_trait]
impl OperatorHandler for Double {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        let amount = invocation
            .input
            .get("amount")
            .and_then(Value::as_i64)
            .ok_or_else(|| OperatorError::new("AMOUNT_INVALID", "amount is required"))?;
        Ok(OperatorOutput {
            output: json!({"total": amount * 2}),
            ..OperatorOutput::default()
        })
    }
}

fn echo<'a>(ctx: &'a mut CodeContext, input: Value) -> CodeEntrypointFuture<'a> {
    Box::pin(async move {
        let _ = ctx;
        Ok::<Value, CodeError>(input)
    })
}

async fn run_custom_operator() -> Result<Value, Box<dyn std::error::Error>> {
    let descriptor = OperatorDescriptor {
        kind: OPERATOR_KIND.into(),
        schema_version: 1,
        label: "Smoke".into(),
        description: "Consumer-owned operator".into(),
        category: "business".into(),
        icon: "box".into(),
        config_schema: json!({"type": "object"}).as_object().cloned().unwrap_or_default(),
        output_schema: json!({"type": "object"}).as_object().cloned().unwrap_or_default(),
        graph_rules: json!({"type": "object"}).as_object().cloned().unwrap_or_default(),
        effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
        ..OperatorDescriptor::default()
    };
    let package = StaticConnectorPackage::from_registrations(
        "acme.smoke",
        "acme.smoke",
        "1.0.0",
        vec![OperatorRegistration::new(descriptor, Arc::new(Double))],
    );
    let host = HostBuilder::in_memory().install(package).build()?;
    let mut runtime = FlektorRuntime::from_host(host)?;
    runtime.register(WorkflowSource::Json(
        json!({
            "api_version": "1.0.0",
            "workflow": {"id": "installed-rust-operator", "entry": ["total"]},
            "nodes": [{"id": "total", "operation": OPERATOR_KIND, "input": {"amount": 21}}]
        })
        .to_string(),
    ))?;
    runtime.serve()?;
    let started = runtime
        .start_durable("installed-rust-operator", json!({}), json!({}))
        .await?;
    let execution = started.execution.clone().ok_or("missing execution reference")?;
    let view = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(view) = runtime.read_handle().load_execution(&execution).await?
                && matches!(view.status, WorkflowStatus::Succeeded | WorkflowStatus::Failed)
            {
                return Ok::<_, Box<dyn std::error::Error>>(view);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    runtime.shutdown(Duration::from_secs(2)).await?;
    assert_eq!(view.status, WorkflowStatus::Succeeded);
    Ok(Value::Object(view.nodes["total"].output.as_ref().clone()))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Arrange
    let definition = CodeWorkflowDefinition::builder("installed-rust-code", "1.0.0")
        .entrypoint("echo", echo)?;
    let mut workers = CodeWorkerRegistry::default();
    workers.register_workflow(definition.clone())?;
    let extension = flektor_sdk::code::host::workflow_extension(Arc::new(workers))?;
    let app = Flektor::builder(Scope::new("smoke-org", "default", "default"))
        .options(HostOptions::default())
        .transport(SessionTransport::Loopback)
        .composition(HostComposition::stateless().mount_workflow_extension(extension))
        .build()
        .await?;

    // Act
    let operator_output = run_custom_operator().await?;
    let registration = app
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "installed-rust-smoke", "entry": ["finish"]},
            "nodes": [{
                "id": "finish",
                "operation": "core.end",
                "input": {"stateless": true}
            }]
        }))
        .await?;
    let result = app.run(&registration, json!({})).await?;
    app.register(definition).await?;
    let code_local = app
        .run("installed-rust-code", json!({"message": "local"}))
        .await?;
    let remote = Flektor::connect(app.connection().ok_or("missing managed connection")?)
        .await?;
    let remote_registration = remote
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "installed-rust-smoke-remote", "entry": ["finish"]},
            "nodes": [{
                "id": "finish",
                "operation": "core.end",
                "input": {"stateless": true}
            }]
        }))
        .await?;
    let remote_result = remote.run(&remote_registration, json!({})).await?;
    let remote_code = remote
        .run("installed-rust-code", json!({"message": "remote"}))
        .await?;
    remote.close().await?;
    let close = app.close().await;

    // Assert
    assert!(
        matches!(result.status.as_str(), "completed" | "succeeded"),
        "unexpected terminal status: {}", result.status
    );
    assert_eq!(result.output, Some(json!({"stateless": true})));
    assert_eq!(remote_result.status, ExecutionStatus::Succeeded);
    assert_eq!(remote_result.output, Some(json!({"stateless": true})));
    assert_eq!(code_local.status, ExecutionStatus::Succeeded);
    assert_eq!(code_local.output, Some(json!({"message": "local"})));
    assert_eq!(remote_code.status, ExecutionStatus::Succeeded);
    assert_eq!(remote_code.output, Some(json!({"message": "remote"})));
    assert!(operator_output.to_string().contains("42"), "operator output: {operator_output}");
    close?;
    let sdk_version = std::env::var("FLEKTOR_SMOKE_SDK_VERSION")
        .unwrap_or_else(|_| "unknown".to_owned());
    let target = std::env::var("FLEKTOR_SMOKE_TARGET")
        .unwrap_or_else(|_| format!("{}-{}", std::env::consts::ARCH, std::env::consts::OS));
    println!(
        "loaded Flektor Rust SDK {sdk_version} target={target} host=in-process"
    );
    Ok(())
}
'''


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True, help="native Rust target triple")
    parser.add_argument("--offline", action="store_true", help="resolve Cargo dependencies offline")
    parser.add_argument("--plugin-sdk-path", type=pathlib.Path)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--sdk-version", help="published flektor-sdk version to resolve from crates.io")
    source.add_argument("--sdk-path", type=pathlib.Path, help="local source path for development smoke runs")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    with tempfile.TemporaryDirectory(prefix="flektor-rust-consumer-") as temporary:
        root = pathlib.Path(temporary)
        (root / "src").mkdir()
        if args.sdk_path:
            dependency = (
                'flektor-sdk = { '
                f'path = "{args.sdk_path.resolve().as_posix()}", '
                'default-features = false, features = ["code", "testing"] }'
            )
        else:
            dependency = f'flektor-sdk = {{ version = "={args.sdk_version}", default-features = false, features = ["code", "testing"] }}'
        manifest = f'''[package]
name = "flektor-installed-rust-smoke"
version = "0.0.0"
edition = "2024"

[dependencies]
{dependency}
async-trait = "0.1"
serde_json = "1"
tokio = {{ version = "1", features = ["macros", "rt"] }}
'''
        contract_patches = []
        if args.plugin_sdk_path:
            contract_patches.append(
                f'flektor-plugin-sdk = {{ path = {json.dumps(str(args.plugin_sdk_path.resolve()))} }}'
            )
        if contract_patches:
            manifest += "\n[patch.crates-io]\n" + "\n".join(contract_patches) + "\n"
        (root / "Cargo.toml").write_text(manifest, encoding="utf-8")
        (root / "src/main.rs").write_text(CONSUMER, encoding="utf-8")
        manifest_path = str(root / "Cargo.toml")
        environment = os.environ.copy()
        environment["FLEKTOR_SMOKE_TARGET"] = args.target
        environment["FLEKTOR_SMOKE_SDK_VERSION"] = args.sdk_version or "workspace source"
        fetch = ["cargo", "fetch", "--manifest-path", manifest_path, "--target", args.target]
        if args.offline:
            fetch.append("--offline")
        for attempt in range(1, 6):
            result = subprocess.run(fetch, cwd=root, env=environment)
            if result.returncode == 0:
                break
            if args.sdk_path or attempt == 5:
                result.check_returncode()
            delay = attempt * 15
            print(f"Cargo registry resolution failed; retrying in {delay}s ({attempt}/5)", flush=True)
            time.sleep(delay)

        metadata = json.loads(
            subprocess.run(
                ["cargo", "metadata", "--format-version", "1", "--locked", "--manifest-path", manifest_path],
                check=True,
                cwd=root,
                env=environment,
                capture_output=True,
                text=True,
            ).stdout
        )
        retired = sorted(
            {package["name"] for package in metadata["packages"]}
            & {"flektor-plugins", "flektor-macros"}
        )
        if retired:
            raise SystemExit(f"consumer resolved retired Flektor packages: {', '.join(retired)}")

        command = ["cargo", "run", "--locked", "--manifest-path", manifest_path, "--target", args.target]
        if args.offline:
            command.append("--offline")
        subprocess.run(command, check=True, cwd=root, env=environment)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
