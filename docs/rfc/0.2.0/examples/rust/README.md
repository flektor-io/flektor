# Rust order consumer

Use the [shared workflow](../../../../../examples/quickstart/workflow.yaml) and the current [consumer](../../../../../examples/quickstart/rust/src/main.rs). Run from the matching quickstart project. Both versions must produce the [same order](../../../../../examples/quickstart/expected.json).

## Current raw API

```text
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
```

## Proposed typed consumer

Compile with flektor-sdk runtime, serde derive, serde_json and Tokio macros plus rt. Use the
existing workflow.yaml. Run as an external crate after 27A. The example deliberately checks
the close result even when execution fails.

```text
use std::error::Error;
use std::fs;
use flektor_sdk::{Flektor, Scope, Workflow};
use serde::{Deserialize, Serialize};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Order { order_id: u32 }

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Processed { order_id: u32, status: String }

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let graph = Workflow::from_yaml(&fs::read_to_string("workflow.yaml")?)?;
    let session = Flektor::create(Scope::new("acme", "quickstart", "development")).await?;
    let result = async {
        let orders = session.register_typed::<Order, Processed>(graph).await?;
        orders.run(Order { order_id: 42 }).await?.require_success()
    }.await;
    let closed = session.close().await;
    let order = result?;
    closed?;
    assert_eq!(order.order_id, 42);
    assert_eq!(order.status, "processed");
    Ok(())
}
```

Add a compile-fail fixture passing a bool as order_id. Change the final node to return a string
ID in a second fixture. Assert a decode failure with the original execution ID and one start.
For a durable run replace creation with the builder from the [Rust design](../../contracts/rust-api.md),
select PostgreSQL, start, persist the actual execution and run reference, close and reconnect.
Read the stored result after restart without starting the same order again. Also run with
Flektor::connect and verify remote shutdown leaves the Host alive.

## Custom event sink on a stateless Host

Current public composition with a neutral port. Compile with runtime, async-trait and the
matching flektor-contracts package. The Host and caller share the sink for as long as events
may arrive. The counter needs no additional task or blocking lock. Count callbacks without
retaining event payloads.

```text
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use async_trait::async_trait;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{RuntimeEvent, RuntimeEventSink};
use flektor_sdk::{Flektor, FlektorError, Scope};
use flektor_sdk::host::{AdapterBundle, HostComposition};

#[derive(Default)]
struct Counter(AtomicUsize);

#[async_trait]
impl RuntimeEventSink for Counter {
    async fn emit(&self, _: &NodeContext, _: RuntimeEvent) -> Result<(), CoreError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

async fn observed(scope: Scope, counter: Arc<Counter>) -> Result<Flektor, FlektorError> {
    let sink: Arc<dyn RuntimeEventSink> = counter;
    let extensions = AdapterBundle::new().port("event_sink", sink);
    let composition = HostComposition::stateless().with_extensions(extensions)?;
    Flektor::builder(scope).composition(composition).build().await
}
```

Replace session creation in the consumer with observed(scope, counter.clone()). Retain the
original Arc for verification after close. Require a positive count from the order flow.
Do not replace execution storage via with_extensions. For a custom durable bundle use
HostComposition::durable and require the [intent tests](../../contracts/execution-guarantees.md).
