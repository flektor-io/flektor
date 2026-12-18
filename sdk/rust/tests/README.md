# Cross-layer tests

## Owns

Scenarios that verify behavior across repository layers.

## Depends on

The public SDK or the root playground for private composition scenarios.

## Does not own

Focused unit tests, which live beside their implementation.

## Replay regressions in an external consumer

`external-session-consumer/tests/replay_regression.rs` loads the checked-in exported history fixture
and runs `check_replay` against the public SDK API. Run it from the repository root with:

```sh
cargo test --locked --manifest-path sdk/rust/tests/external-session-consumer/Cargo.toml --test replay_regression
```

The fixture records a successful, complete workflow history. Keep it stable as an exported SDK
artifact so replay compatibility is checked from outside the workspace package.
