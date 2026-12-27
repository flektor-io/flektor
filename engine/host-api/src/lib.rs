//! Canonical domain and Host contracts shared by the SDK and external adapters.

pub use flektor_plugin_sdk::json_schema;

#[cfg(feature = "http-egress")]
pub mod egress;
#[cfg(any(feature = "protocol", feature = "egress", feature = "tls-provider"))]
pub mod tls;

pub mod configuration;
pub mod domain;
pub mod durable;
pub mod durable_migration;
pub mod durable_record;
pub mod durable_signals;
#[doc(hidden)]
pub mod durable_store;
pub mod durable_types;
pub mod entity;
pub mod host;
pub mod node;
pub mod operators;
#[doc(hidden)]
pub mod platform;
pub mod port_bridge;
pub mod ports;
pub mod queue;
pub mod telemetry;

#[cfg(feature = "egress-policy")]
pub use ports::{PINNED_ADDRESSES_METADATA_KEY, PinnedAddresses, PinnedAddressesError};
