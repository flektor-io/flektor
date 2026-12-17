use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_core::kernel::{
    CallResult, EffectClass, EffectDeclaration, HandlerRegistry, KernelCancellation,
    KernelDefinition, KernelFailure, KernelProfile, KernelStep, OperationHandler,
    OperatorDescriptor, PendingCall, RunOptions, run_to_completion,
};
use futures::executor::block_on;
use serde_json::{Map, Value, json};
use std::error::Error;
use std::io::{self, Write};

struct LookupHandler;

#[async_trait]
impl OperationHandler for LookupHandler {
    async fn handle(&self, call: PendingCall, _cancellation: KernelCancellation) -> CallResult {
        CallResult::Success(json!({"value": call.input["key"]}))
    }
}

struct FormatHandler;

#[async_trait]
impl OperationHandler for FormatHandler {
    async fn handle(&self, call: PendingCall, _cancellation: KernelCancellation) -> CallResult {
        CallResult::Success(json!({"message": call.input["value"]}))
    }
}

struct UnavailableLookupHandler;

#[async_trait]
impl OperationHandler for UnavailableLookupHandler {
    async fn handle(&self, _call: PendingCall, _cancellation: KernelCancellation) -> CallResult {
        CallResult::Failure(KernelFailure::new("APP.LOOKUP.UNAVAILABLE", true))
    }
}

fn object_schema() -> Map<String, Value> {
    Map::from_iter([("type".to_owned(), json!("object"))])
}

fn descriptor(kind: &str) -> OperatorDescriptor {
    OperatorDescriptor {
        kind: kind.to_owned(),
        schema_version: 1,
        config_schema: object_schema(),
        output_schema: object_schema(),
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        label: "Application operation".into(),
        ..OperatorDescriptor::default()
    }
}

fn run(lookup: impl OperationHandler + 'static) -> Result<KernelStep, Box<dyn Error>> {
    let profile = KernelProfile::v1()
        .with_operation(descriptor("app.lookup"))
        .with_operation(descriptor("app.format"));
    let document = json!({
        "api_version": "1.0.0",
        "workflow": {"id": "two-handlers", "entry": ["lookup", "format"], "response_node": "format"},
        "nodes": [
            {"id": "lookup", "operation": "app.lookup", "input": {"key": "@event.key"}},
            {"id": "format", "operation": "app.format", "input": {"value": "@event.key"}}
        ]
    });
    let definition =
        KernelDefinition::compile(serde_json::to_vec(&document)?.as_slice(), &profile)?;
    let mut handlers = HandlerRegistry::default();
    handlers.register("app.lookup", lookup)?;
    handlers.register("app.format", FormatHandler)?;
    let now =
        DateTime::<Utc>::from_timestamp(1_798_761_600, 0).ok_or("invalid example timestamp")?;
    Ok(block_on(run_to_completion(
        &definition,
        json!({"key": "customer-42"}),
        RunOptions::new("example-run", now),
        &handlers,
        Default::default(),
    ))?)
}

fn main() -> Result<(), Box<dyn Error>> {
    let success = run(LookupHandler)?;
    assert!(matches!(
        success,
        KernelStep::Completed { ref output, .. }
            if output == &json!({"message": "customer-42"})
    ));
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "success: {}", serde_json::to_string(&success)?)?;

    let failure = run(UnavailableLookupHandler)?;
    assert!(matches!(
        failure,
        KernelStep::Failed { ref error }
            if error.code == "APP.LOOKUP.UNAVAILABLE" && error.retryable
    ));
    writeln!(
        stdout,
        "typed failure: {}",
        serde_json::to_string(&failure)?
    )?;
    Ok(())
}
