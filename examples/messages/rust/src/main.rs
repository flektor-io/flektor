use std::env;

use flektor_sdk::{Flektor, FlektorConnection, MessageOptions, QueryOptions, Scope, SdkExecutionRef};
use serde::Serialize;

#[derive(Serialize)]
struct StatusUpdate<'a> {
    status: &'a str,
}

#[derive(Serialize)]
struct SignalPayload<'a> {
    source: &'a str,
}

#[derive(Serialize)]
struct EmptyPayload {}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = env::var("FLEKTOR_ENDPOINT")?;
    let token = env::var("FLEKTOR_TOKEN")?;
    let execution_id = env::var("FLEKTOR_EXECUTION_ID")?;
    let run_id = env::var("FLEKTOR_RUN_ID")?;
    let execution = SdkExecutionRef::new(execution_id, run_id);
    let connection = FlektorConnection::new(
        endpoint,
        Scope::new("example-org", "messages", "development"),
    )?
    .with_token(token);
    let app = Flektor::connect(connection).await?;

    let update = app
        .executions()
        .update(
            &execution,
            "setStatus",
            &StatusUpdate { status: "approved" },
            MessageOptions::default(),
        )
        .await?;
    let query = app
        .executions()
        .query::<_, String>(
            &execution,
            "status",
            &EmptyPayload {},
            QueryOptions::default(),
        )
        .await?;
    let result = app
        .executions()
        .update_result::<String>(&execution, &update.update_id)
        .await?;
    let signal = app
        .executions()
        .signal(
            &execution,
            "approve",
            &SignalPayload {
                source: "rust-example",
            },
            MessageOptions::default(),
        )
        .await?;

    if query.payload != "approved"
        || result.output.as_deref() != Some("approved")
        || !signal.accepted
    {
        return Err("workflow message response did not match the example".into());
    }
    println!(
        "messages example passed at revision {}",
        query.observed_revision
    );
    app.close().await?;
    Ok(())
}
