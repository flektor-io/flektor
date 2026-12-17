//! Tabular data operations delegated through bounded host capabilities.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

#![recursion_limit = "256"]

extern crate self as dataframe;

pub mod config;
pub mod contract;
pub mod definition;

pub use config::{DataFrameConfig, DataFrameError};
pub use contract::{
    DataFrameInfrastructure, DataFrameInvocationContext, DataFrameRequest, DataFrameResponse,
};
pub use definition::{CAPABILITY, DataframeConnector, KIND, OWNER, SQL_QUERY_CAPABILITY};
