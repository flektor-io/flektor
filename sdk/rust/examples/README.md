# Rust SDK examples

- `playground.rs`: validates, explains and simulates the workflows of `contracts/1.0.0/fixtures/sdk-playground.json`. Set `FLEKTOR_CONFORMANCE_FIXTURE` to use another fixture.

Run it from the repository root:

```sh
cargo run --locked -p flektor-sdk --features testing --example playground
```

For a first application, start with the [Rust quickstart](../../../examples/quickstart/rust/README.md).

## Owns

Small programs that exercise the public SDK.

## Depends on

The public SDK API and the versioned contracts.

## Does not own

Production workflow implementations.
