//! Provider-neutral SQL query operations and connection-pool contracts.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

extern crate self as sql;

pub mod config;
pub mod contract;
pub mod definition;

pub use config::{
    DatabaseConfig, DatabaseLimits, DatabaseOperation, SqlDriver, SqlParameter, SqlResultConfig,
    SqlTransactionConfig, SqlTransactionStatement, SqlValue,
};
pub use contract::{SqlInfrastructure, SqlInvocationContext, SqlRequest, SqlResponse};
pub use definition::{
    BATCH_CAPABILITY, BATCH_KIND, EXECUTE_CAPABILITY, EXECUTE_KIND, KIND, OWNER, QUERY_CAPABILITY,
    SqlConnector,
};
