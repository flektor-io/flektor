//! Provider-neutral HTTP request and GraphQL operation contracts.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

#![allow(clippy::duplicate_mod, clippy::module_inception)]

extern crate self as http;

pub(crate) mod connector;
pub mod contract;
pub(crate) mod graphql;

pub use connector::config;
pub use connector::{CAPABILITY, GRAPHQL_CAPABILITY, GRAPHQL_KIND, GraphqlConfig, KIND, OWNER};
pub use connector::{config::HttpConfig, parse_request_config};
pub use contract::{
    GraphqlRequest, HeaderValues, HttpInfrastructure, HttpInvocationContext, HttpRequest,
    HttpResponse,
};

#[doc(hidden)]
#[cfg(feature = "http")]
pub mod internal {
    pub use crate::http::connector::{
        CAPABILITY, GRAPHQL_CAPABILITY, GRAPHQL_KIND, KIND, OWNER, descriptor, graphql_descriptor,
        graphql_validator,
    };
}

pub struct HttpConnector;
