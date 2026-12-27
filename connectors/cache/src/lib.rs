//! Provider-neutral key-value operations and deterministic content-addressed fingerprinting.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on the neutral plugin
//! contract. Its operators are registered by the host, which supplies required
//! capabilities, secrets, and execution policy.

extern crate self as cache;

pub mod config;
pub mod contract;
pub mod definition;
pub mod fingerprint;

pub use config::{CacheCodecConfig, CacheConfig};
pub use definition::{CacheConnector, KIND, OWNER};
pub use fingerprint::{CacheInput, ContentFingerprinter};
