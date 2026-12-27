# Rust quickstart

Check [release availability](../../../docs/reference/release-availability.md) before installing the
registry dependency. From a checkout, use the
[order fulfillment scenarios](../../order-fulfillment/README.md#run-the-scenarios-from-a-checkout).

Run `cargo run` from this directory to execute the shared order workflow. To exercise the engine-backed
test session with manual time, a mocked payment, retries, and compensation, run
`cargo test --test workflow_testing`.

`tests/consumer_tasks.rs` checks the other tasks of an application: run them with
`cargo test --test consumer_tasks`. The
[consumer task guide](../../../docs/guides/consumer-tasks.md) lists them and shows how
`src/recovery.rs` keeps the run error when `close` also fails.

See the [step-by-step quickstart](../../../docs/getting-started/rust.md) for the program
and expected result.

The packages are not published yet, so this project does not resolve from a registry. Follow
[run it with local candidate artifacts](../../../docs/getting-started/rust.md#run-it-with-local-candidate-artifacts)
in a copy of this directory outside the checkout. The expected output is
`{"orderId":42,"status":"processed"}`.
