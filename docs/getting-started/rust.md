# Get started with Rust

## Requirements and installation

Install Rust 1.95 or newer, then add the published `flektor-sdk` crate. The SDK packages its generated Protocol Buffers code, so a consumer build does not need `protoc`.

```toml
[dependencies]
flektor-sdk = { version = "0.1", features = ["runtime", "testing"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt"] }
```

Copy [`workflow.yaml`](../../examples/quickstart/workflow.yaml) next to `src/main.rs`. The complete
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

Run `cargo run`. The expected output is `{"orderId":42,"status":"processed"}`. The published
published SDK exposes a stateless managed Host; the example needs no external service at runtime. The
Host retains terminal executions in memory for five minutes and at most 256 executions by default
so `get`, timeline, and trace diagnostics remain available briefly after completion. This is not
durable storage.

The quickstart project also includes a tested engine-backed workflow example. Run
`RUST_MIN_STACK=4194304 cargo test --test workflow_testing` to exercise virtual time, mocked operator
replies, retry trace entries, and compensation. The test-session driver runs on the caller's Tokio
runtime, so Rust test-harness threads need a 4 MiB stack. This volatile session does not test
durable recovery.

To use a remote Host instead, replace the managed session with
`Flektor::connect(FlektorConnection::new(endpoint, scope)?.with_token(token)).await?` and import
`FlektorConnection`; the registration and run calls stay the same. A session can derive a narrower
project or environment with `app.with_scope("billing", "staging")` in Rust.

## Persistence scope in 1.0

The base Rust quickstart uses a stateless managed Host. Flektor 1.0 supports PostgreSQL as its only
durable backend through the opt-in `postgres` feature; SQLite is not supported. The PostgreSQL
adapter and migration API are included only when that feature is selected. Run schema migrations
before startup and verify the exact packaged consumer against a real PostgreSQL service before
relying on durable recovery.
