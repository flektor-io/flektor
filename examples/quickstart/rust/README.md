# Rust quickstart

Install the published `flektor-sdk` crate, then run
`RUST_MIN_STACK=4194304 cargo test --test workflow_testing` and `cargo run` from this directory. The
test session runs on the caller's Tokio runtime, so its Rust test thread needs a 4 MiB stack. The
example uses the stateless managed Host and needs no external service at runtime.

The Host retains terminal executions in memory for five minutes and at most 256 executions by
default for brief `get`, timeline, and trace diagnostics. This window is not durable storage.

The shared `workflow.yaml` maps an order identifier, sets its status, and returns the result. The
tested `TestSession` example in `tests/workflow_testing.rs` advances a five-second delay without
sleeping, retries a mocked payment, and checks compensation and trace fields.
