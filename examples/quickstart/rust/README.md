# Rust quickstart

Run `cargo run` from this directory to execute the shared order workflow. To exercise the engine-backed
test session with manual time, a mocked payment, retries, and compensation, run
`RUST_MIN_STACK=4194304 cargo test --test workflow_testing`.

See the [step-by-step quickstart](../../../docs/getting-started/rust.md) for the program
and expected result.
