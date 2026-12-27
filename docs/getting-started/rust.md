# Get started with Rust

Use this guide to set up a standalone Rust project when `flektor-sdk` is listed as published in
[release availability](../reference/release-availability.md). To run a workflow from a checkout
and explore approval, retries, and compensation, use the
[order fulfillment scenarios](../../examples/order-fulfillment/README.md#run-the-scenarios-from-a-checkout).

## Requirements and installation

Install Rust 1.95 or newer, then add the published `flektor-sdk` crate. The SDK packages its generated Protocol Buffers code, so a consumer build does not need `protoc`.

```toml
[dependencies]
flektor-sdk = { version = "0.1", features = ["runtime"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt"] }

# Unoptimized dependencies need more stack than the 1 MiB main thread of a Windows program.
[profile.dev.package."*"]
opt-level = 1
```

The profile section applies to debug builds only. Without it, a debug build needs a 2 MiB stack to run
a workflow. That is the default of a Tokio worker thread, but Windows gives the main thread 1 MiB.
Release builds do not need it.

Copy [`workflow.yaml`](../../examples/quickstart/workflow.yaml) into the project root. The complete
program parses it, creates a managed Host, registers the workflow, runs an order, and closes the
session:

<!-- run -->
```rust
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

Run `cargo run` from the project root. The expected output is `{"orderId":42,"status":"processed"}`.
The managed Host runs locally in memory and needs no database.

For your next step, [write and test a workflow](../guides/write-and-test-a-workflow.md), connect to
a [remote Host](../../sdk/rust/src/README.md), or [deploy with PostgreSQL](../guides/production.md).
