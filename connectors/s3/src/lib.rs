//! Feature-gated bounded S3 object downloads and uploads through a host capability.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

#![cfg(feature = "s3")]
#![allow(clippy::duplicate_mod, clippy::module_inception)]

extern crate self as s3;

pub(crate) mod connector;
pub mod contract;

pub use connector::{CAPABILITY, GET_KIND, OWNER, PUT_KIND, S3Config};
pub use contract::{S3Infrastructure, S3Operation, S3Request, S3Response};

#[doc(hidden)]
#[cfg(feature = "s3")]
pub mod internal {
    pub use crate::s3::connector::{
        Operation, descriptor, kind, validate_get_config, validate_put_config,
    };
}

pub struct S3Connector;
