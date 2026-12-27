//! Python-compatible workflow execution through the Wasm and sidecar contracts.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

pub mod config;
pub mod contract;
pub mod definition;

pub use config::PythonConfig;
pub use contract::{PythonInfrastructure, PythonInvocationContext, PythonRequest, PythonResponse};
pub use definition::{CAPABILITY, KIND, OWNER, PythonConnector};
