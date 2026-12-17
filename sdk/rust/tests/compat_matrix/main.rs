//! Cross-version compatibility matrix against the frozen baseline.
//!
//! No earlier release is published, so the matrix freezes the current behavior as the `N-1`
//! baseline under `contracts/1.0.0/fixtures/compat/baseline/`: negotiation and control
//! transcripts and the Code/Wasm component contract surfaces. The first
//! incompatible change fails here until it is recorded as a documented re-baseline.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

mod baseline;
mod bindings;
mod generator;
mod hosts;
mod manifest;
mod negotiation;
mod replay;
mod transcript;
mod transcripts;
