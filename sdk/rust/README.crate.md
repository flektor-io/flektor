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
`runtime` to start a managed Host or `client` to connect to an existing Host. The deprecated
`graph` feature aliases `runtime` and `client` for one minor release.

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

| Feature | Purpose | Unique package names* |
| --- | --- | ---: |
| `authoring` (default) | Graph authoring and validation without Host-only transport or process-memory dependencies. | 128 |
| `runtime` | Managed stateless Host, `Flektor::create`, and generic component management. | 202 |
| `client` | Authenticated remote sessions through `Flektor::connect`. | 186 |
| `unstable-server` | `runtime` plus Incubating HTTP ingress. | 205 |
| `code` | `runtime` plus Rust Code workflows. | 202 |
| `postgres` | `runtime` plus PostgreSQL-backed Host persistence. | 229 |
| `plugins` | `runtime` plus signed component hosting and management. | 202 |
| `testing` | Authoring plus engine-backed test sessions and fixtures. | 128 |
| `connector-http`, `connector-sql` | `runtime` plus the first-party HTTP or SQL connector and provider. | 209, 202 |
| `graph` | Deprecated alias for `runtime` plus `client`, retained for one minor release. | 202 |
| `graph-code` | Deprecated Graph alias plus Code; prefer `code` for new consumers. | 202 |

*Unique package names in the assembled normal dependency graph, including `flektor-sdk` itself.
Counts follow the lockfile resolved by the publication check and can change with dependency updates.
Unprefixed Incubating feature names are transitional aliases and will be removed before the first
registry publication. The `unstable-` prefix marks features with no compatibility promise.
| `yaml` | YAML workflow parsing. |
| `decimal` | Deterministic decimal expression operations. |
| `metrics`, `campaign-metrics` | Runtime and campaign metrics. |
| `node-cache-compression` | Compression for workflow node caches. |
| `remote-url`, `schedules-tz` | Remote workflow references and time-zone-aware schedules. |
| `secret-env`, `secret-file` | Environment and file-backed secret resolvers. |

Other features and their compatibility limits are described in the
[Rust SDK guide](https://github.com/flektor-io/flektor/blob/main/sdk/rust/src/README.md).

## Support

The 0.1.0 SDK API follows the versioned Flektor contracts. The crate supports the workspace
minimum Rust version, currently Rust 1.95.0. Report reproducible defects and security concerns in
the [Flektor repository](https://github.com/flektor-io/flektor).

## Documentation

- [API reference](https://docs.rs/flektor-sdk)
- [Rust getting-started guide](https://github.com/flektor-io/flektor/blob/main/docs/getting-started/rust.md)
- [Feature guides](https://github.com/flektor-io/flektor/tree/main/docs/features)
