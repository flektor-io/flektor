//! Operational support shared by private Flektor hosts.
//!
//! This module composes host-side capability providers, service sessions, and data-plane
//! coordination without owning workflow semantics or connector-specific clients. [`ports`]
//! defines bounded host requests, [`capability_bridge`] handles authorization, schema checks,
//! retries, readiness, and cancellation, and [`data_plane`] coordinates CDC and ETL state through
//! engine ports.
//!
//! # Invariants
//!
//! Preserve idempotency identity, typed error classification, CDC fencing and checkpoint order,
//! journal continuity, cancellation, bounded payloads, and backpressure. Secret handles may cross
//! this boundary; resolved secret values must not enter durable state.

pub mod capability_bridge;
pub mod data_plane;
pub mod deployment;
#[cfg(any(feature = "external-execution", feature = "host-support"))]
pub use super::external_execution;
pub mod ports;
pub mod service_invoker;
