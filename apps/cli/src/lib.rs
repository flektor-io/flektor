//! Flektor command operations and local Host lifecycle.
//!
//! Durable Host storage is provided by PostgreSQL. Local development can run statelessly.

mod admin_client;
mod client;
mod commands;
mod context;
mod host_error;
mod local;
pub mod operations;
mod output;
mod plugin_registry;
mod providers;
mod server_profile;

pub use local::{LocalHostExit, LocalHostProcess, LocalHostRunner};
pub use server_profile::{ServerProfile, ServerProfileError};
