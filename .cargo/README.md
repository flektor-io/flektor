# Cargo configuration

## Owns

Workspace-wide Cargo configuration files.

The `wasm32-unknown-unknown` target sets a 2 MiB Wasm stack. The browser Graph kernel exceeds the
default 1 MiB linker stack in Chrome; the larger stack is required for the runtime path to complete.

`audit.toml` mirrors the scoped RustSec ignores recorded in the root `deny.toml`, so `cargo audit`
and `cargo deny` agree. The Polars exceptions apply to the opt-in DataFrame provider; the
`astral-tokio-tar` exception applies only to Testcontainers development dependencies. Remove each
exception when its upstream dependency graph no longer needs it.

## Depends on

The workspace manifest and pinned Rust toolchain.

## Does not own

Crate-specific dependencies or source code.
