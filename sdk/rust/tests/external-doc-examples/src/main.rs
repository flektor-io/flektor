#![allow(dead_code)]

use std::error::Error;

use flektor_sdk::code::host::{CodeEntrypointFuture, CodeWorkflowDefinition};
use flektor_sdk::code::runtime::{CodeContext, CodeError};
use flektor_sdk::{Flektor, WorkflowRef};
use serde_json::Value;

fn normalize<'a>(context: &'a mut CodeContext, input: Value) -> CodeEntrypointFuture<'a> {
    Box::pin(async move {
        let _ = context;
        Ok::<_, CodeError>(input)
    })
}

async fn register_and_run(app: &Flektor) -> Result<(), Box<dyn Error>> {
    let definition = CodeWorkflowDefinition::builder("normalize", "1.0.0")
        .entrypoint("normalize", normalize)?;
    let registration = app.register(definition).await?;
    let _result = app.run(registration, serde_json::json!({})).await?;
    let _namespaced = WorkflowRef::in_namespace("orders", "normalize", "1.0.0");
    Ok(())
}

fn main() {}
