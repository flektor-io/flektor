# Flektor Rust SDK

`flektor-sdk` is the supported Rust API for authoring workflows and running them in a managed
Flektor Host. It provides workflow validation, a local stateless Host, execution diagnostics, and
opt-in Code and connector integrations.

## Install

```toml
[dependencies]
flektor-sdk = "0.1"
```

The default `authoring` profile includes workflow authoring, validation, and YAML parsing. Add
`runtime` to start a managed Host or `client` to connect to an existing Host.

## Quickstart

```rust
use flektor_sdk::Workflow;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workflow = Workflow::from_json(
        r#"{"apiVersion":"1.0.0","workflow":{"id":"hello","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping","input":{}}]}"#,
    )?;

    assert!(workflow.validate().valid());
    println!("{}", workflow.digest());
    Ok(())
}
```

## Features

| Feature | Purpose |
| --- | --- |
| `authoring` (default) | Graph authoring and validation, without a Host. |
| `runtime` | Managed stateless Host, `Flektor::create`, and generic component management. |
| `client` | Authenticated remote sessions through `Flektor::connect`. |
| `server` | `runtime` plus HTTP ingress. |
| `code` | `runtime` plus Rust Code workflows. |
| `postgres` | `runtime` plus PostgreSQL-backed Host persistence. |
| `plugins` | `runtime` plus signed component hosting and management. |
| `json-schema-derive` | Operation schemas derived from Rust types. |
| `testing` | Authoring plus engine-backed test sessions and fixtures. |
| `yaml` | YAML workflow parsing. |
| `decimal` | Deterministic decimal expression operations. |
| `metrics`, `campaign-metrics` | Runtime and campaign metrics. |
| `node-cache-compression` | Compression for workflow node caches. |
| `remote-url`, `schedules-tz` | Remote workflow references and time-zone-aware schedules. |
| `secret-env`, `secret-file` | Environment and file-backed secret resolvers. |

Other features and their compatibility limits are described in the
[Rust SDK guide](https://github.com/flektor-io/flektor/blob/main/sdk/rust/src/README.md).

## Add your own operation

An operation is an asynchronous function. Register it on the builder and call it from a workflow:

```rust,no_run
use flektor_sdk::plugins::api::{Invocation, OperatorError, OperatorRegistration};
use flektor_sdk::{Flektor, Scope};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Charge {
    total: u32,
}

#[derive(Serialize)]
struct Payment {
    receipt: String,
}

async fn charge(charge: Charge, _: Invocation) -> Result<Payment, OperatorError> {
    Ok(Payment {
        receipt: format!("paid-{}", charge.total),
    })
}

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let app = Flektor::builder(Scope::new("acme", "shop", "production"))
        .operators([OperatorRegistration::from_fn("APP.PAYMENT:CHARGE", charge)])
        .build()
        .await?;
    app.close().await?;
    Ok(())
}
```

## Support

The 0.1.0 SDK API follows the versioned Flektor contracts. The crate supports the workspace
minimum Rust version, currently Rust 1.95.0. Report reproducible defects and security concerns in
the [Flektor repository](https://github.com/flektor-io/flektor).

## Documentation

- [API reference](https://docs.rs/flektor-sdk)
- [Rust getting-started guide](https://github.com/flektor-io/flektor/blob/main/docs/getting-started/rust.md)
- [Feature guides](https://github.com/flektor-io/flektor/tree/main/docs/features)
