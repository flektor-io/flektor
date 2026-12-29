use std::error::Error;

use flektor_sdk::plugins::api::{EffectClass, Invocation, OperatorError, OperatorRegistration};
use flektor_sdk::{Flektor, Scope, Workflow};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize, JsonSchema)]
struct Destination {
    city: String,
}

#[derive(JsonSchema, Serialize)]
struct Delivery {
    message: String,
}

async fn estimate_delivery(
    destination: Destination,
    _: Invocation,
) -> Result<Delivery, OperatorError> {
    let days = match destination.city.as_str() {
        "Madrid" => "tomorrow",
        _ => "in three days",
    };
    let message = format!("Your order arrives in {} {days}.", destination.city);
    println!("{message}");

    Ok(Delivery { message })
}

/// The operation that a workflow can call. Its schemas come from the types above.
fn estimate_operation() -> Result<OperatorRegistration, Box<dyn Error>> {
    let operation =
        OperatorRegistration::from_fn("APP.SHIPPING:ESTIMATE_DELIVERY", estimate_delivery)
            .with_description("Says when an order arrives in a city.")
            .with_effect(EffectClass::Pure)
            .with_schemas::<Destination, Delivery>()
            .map_err(|_| "invalid operation schema")?;

    Ok(operation)
}

const WORKFLOW: &str = r#"
apiVersion: "1.0.0"
workflow:
  id: "delivery-estimate"
  entry: ["estimate"]
nodes:
  - id: "estimate"
    operation: "APP.SHIPPING:ESTIMATE_DELIVERY"
    input: { city: "@event.city" }
edges: []
"#;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let app = Flektor::builder(Scope::new("local", "shop", "development"))
        .operators([estimate_operation()?])
        .build()
        .await?;

    let registration = app.register(Workflow::from_yaml(WORKFLOW)?).await?;
    let execution = app
        .start(&registration, json!({ "city": "Madrid" }))
        .await?;
    execution.result().await?;

    app.close().await?;

    Ok(())
}
