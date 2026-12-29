//! Core workflow expressions, authoring, planning, and extension contracts.

#[cfg(feature = "full")]
pub(crate) use flektor_contracts as contracts;

#[cfg(feature = "full")]
pub mod application;
#[cfg(feature = "full")]
pub mod engine_api;
pub mod expressions;
#[cfg(feature = "kernel")]
pub mod kernel;

#[cfg(feature = "full")]
pub use application::{
    archive, archive_reader, domain_expressions, operators, plan, semantic, validate,
};
#[cfg(feature = "full")]
pub use engine_api::service;
pub use expressions::*;
#[cfg(feature = "full")]
pub use flektor_contracts::domain;
