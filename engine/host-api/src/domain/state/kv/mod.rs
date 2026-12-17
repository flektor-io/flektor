//! Key/value state models and bounded, idempotent state mutations.

mod durable;
mod patch;

pub use durable::*;
