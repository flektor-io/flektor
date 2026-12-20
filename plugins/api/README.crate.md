# Flektor Plugin SDK

`flektor-plugin-sdk` provides transport-neutral contracts shared by Flektor connector packages and
the Host. It defines package manifests, operator descriptors, invocation data, capabilities,
payloads, and versioned plugin protocol types. It does not start processes or provide concrete host
services.

## Install

```toml
[dependencies]
flektor-plugin-sdk = "1.0"
```

The crate has no default features.

## Quickstart

```rust
use flektor_plugin_sdk::ConnectorPackageManifest;

fn main() {
    let manifest = ConnectorPackageManifest::new("example.echo", "example", "1.0.0");
    assert_eq!(manifest.api_version, 1);
}
```

## Features

| Feature | Purpose |
| --- | --- |
| `json-schema` | Enables the JSON Schema profile and validation helpers. |
| `protocol` | Enables versioned plugin sidecar protocol contract support. |
| `plugin-host` | Marks a consumer that composes plugin hosting contracts. |
| `plugin-manager` | Marks a consumer that composes plugin package management contracts. |

## Support

The published 1.x API follows the versioned Flektor contracts. The crate supports the workspace
minimum Rust version, currently Rust 1.95.0. Report reproducible defects and security concerns in
the [Flektor repository](https://github.com/flektor-io/flektor).

## Documentation

- [API reference](https://docs.rs/flektor-plugin-sdk)
- [Plugin development guide](https://github.com/flektor-io/flektor/blob/main/docs/guides/write-a-connector.md)
- [Versioned contracts](https://github.com/flektor-io/flektor/tree/main/contracts/1.0.0)
