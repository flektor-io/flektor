//! Flektor command operations and local Host lifecycle.
//!
//! This package ships `flektorctl`, and `flektor-server` behind the `server` feature. Its library
//! exports exist for those binaries and for the tests of this repository. They are not a
//! compatibility promise and can change in any release.
//!
//! Durable Host storage is provided by PostgreSQL. Local development can run statelessly.

mod admin_client;
mod client;
mod commands;
mod context;
pub mod host_error;
mod local;
pub mod operation_error;
pub mod operations;
mod output;
mod plugin_registry;
mod providers;
mod server_profile;
mod session;
pub mod ui;

pub use local::{LocalHostExit, LocalHostProcess, LocalHostRunner};
pub use server_profile::{ServerProfile, ServerProfileError};
