use std::error::Error as StdError;
use std::fs;

use flektor_sdk::{Flektor, Scope, Workflow};
use serde_json::json;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn StdError>> {
    let source = fs::read_to_string("workflow.yaml")?;
    let workflow = Workflow::from_yaml(&source)?;
    let app = Flektor::create(Scope::new("acme", "quickstart", "development")).await?;
    let result = async {
        let registration = app.register(workflow).await?;
        app.run(&registration, json!({"orderId": 42})).await
    }
    .await;
    app.close().await?;
    let result = result?;

    println!("{}", result.output.unwrap_or_default());
    Ok(())
}
