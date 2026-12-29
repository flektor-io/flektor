//! Deterministic JSON and JSONL comparison with bounded difference artifacts.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

extern crate self as reconcile;

use flektor_plugin_sdk::{OperatorRegistration, StaticConnectorPackage};

pub mod contract;
pub mod definition;
mod provider;

pub use contract::{CompareRule, ReconcileConfig, ReconcileOptions, Tolerance};
pub use definition::{CAPABILITY, KIND, OWNER, ReconcileConnector};
pub use provider::{package, registration};

impl ReconcileConnector {
    pub fn registration() -> OperatorRegistration {
        registration()
    }

    pub fn package() -> StaticConnectorPackage {
        package()
    }
}
