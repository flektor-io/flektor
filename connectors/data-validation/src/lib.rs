//! JSON Schema validation with inline and resource-backed schema inputs.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

extern crate self as data_validation;

use flektor_plugin_sdk::{OperatorRegistration, StaticConnectorPackage};

pub mod config;
pub mod contract;
pub mod definition;
mod provider;
pub mod validation;

pub use config::{ValidateConfig, ValidateMode};
pub use contract::{ValidationRequest, ValidationResult};
pub use definition::{CAPABILITY, DataValidationConnector, KIND, OWNER};
pub use provider::{package, registration};

impl DataValidationConnector {
    pub fn registration() -> OperatorRegistration {
        registration()
    }

    pub fn package() -> StaticConnectorPackage {
        package()
    }
}
