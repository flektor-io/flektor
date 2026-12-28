# Get started with Rust

Use this guide to set up a standalone Rust project when `flektor-sdk` is listed as published in
[release availability](../reference/release-availability.md). To run a workflow from a checkout
and explore approval, retries, and compensation, use the
[order fulfillment scenarios](../../examples/order-fulfillment/README.md#run-the-scenarios-from-a-checkout).

Nothing is published yet. Until then,
[run this guide with local candidate artifacts](#run-it-with-local-candidate-artifacts).

## Requirements and installation

Install Rust 1.95 or newer and `protoc`, then add the published `flektor-sdk` crate. The `runtime`
feature generates its Protocol Buffers code during the build, so a consumer build needs `protoc` on
`PATH` or in the `PROTOC` variable.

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

## Run it with local candidate artifacts

Use this path until the packages are published. It was verified on Linux x64. A builder packs the
crates from a checkout. The consumer project then needs only the packed files, the
[requirements](#requirements-and-installation) above, a C compiler and access to crates.io for the
third-party dependencies. It needs no checkout.

### Build the artifacts

The builder needs Git, Python 3.11 or newer, the toolchain of
[`rust-toolchain.toml`](../../rust-toolchain.toml) through rustup, and `protoc`. From the repository
root, run:

```sh
cargo fetch --locked
python3 scripts/internal/verify_quickstarts.py --languages rust
export FLEKTOR_ARTIFACTS="$PWD/target/quickstarts/artifacts"
```

The command packs the crates, builds this quickstart outside the repository and runs it. It ends with
`verified quickstart: rust`. The six `.crate` files are in `$FLEKTOR_ARTIFACTS/rust`. Each run of the
verifier replaces that directory, so name all the languages that you need in one run.

### Run the consumer

Create an empty directory outside the checkout. Add `workflow.yaml`, the program above as
`src/main.rs`, and a `Cargo.toml` with a `[package]` section and the manifest above. Set
`FLEKTOR_ARTIFACTS` to the artifact directory, then point Cargo at the packed crates:

```sh
mkdir -p vendor .cargo
for crate in "$FLEKTOR_ARTIFACTS"/rust/*.crate; do tar -xzf "$crate" -C vendor; done
echo '[patch.crates-io]' > .cargo/config.toml
for name in plugin-sdk contracts core runtime host sdk; do
  echo "flektor-$name = { path = \"vendor/flektor-$name-0.1.0\" }" >> .cargo/config.toml
done
cargo run
```

`Cargo.toml` stays as it is for the registry. After publication, delete `.cargo/config.toml`,
`vendor` and `Cargo.lock`. The expected output is `{"orderId":42,"status":"processed"}` and the exit
status is 0, which includes a clean session close.

If this shorter path fails, run the verifier command again. It is the supported check of the same
program.

## Diagnose a failure

The Rust managed Host is compiled into your program, so it has no separate native payload. It also
needs no token and no server. The other two failures occur only with `Flektor::connect`:

| What you see | Cause | Remedy |
| --- | --- | --- |
| `no matching package named` for a `flektor-` crate | Cargo does not use the packed files | Check `.cargo/config.toml` and `vendor` |
| `Flektor request returned HTTP 401` | The server rejects the token | Send the token that the server expects |
| `Flektor request failed`, with `TRANSPORT_UNAVAILABLE` in the `Debug` output | No server answers at the endpoint | Start the server and check the address |

For your next step, [write and test a workflow](../guides/write-and-test-a-workflow.md), connect to
a [remote Host](../../sdk/rust/src/README.md), or [deploy with PostgreSQL](../guides/production.md).
