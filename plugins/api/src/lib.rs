//! Transport-neutral contracts for plugin packages, operators, capabilities, and invocation
//! services.
//!
//! This crate owns the stable shapes exchanged by plugin authors, hosts, and the engine. Package
//! validation, invocation data, payload and artifact contracts, capability metadata, and the
//! versioned sidecar protocol live here; process supervision, registry trust, persistence, and
//! concrete host services belong to the private runtime, host, and manager layers.
//!
//! Start with [`ConnectorPackageManifest`] and [`OperatorDescriptor`] when describing a package,
//! [`Invocation`] and [`ConnectorServices`] when implementing an operator, and
//! [`CapabilityDescriptor`] when declaring host capability policy.

#![cfg_attr(docsrs, warn(missing_docs))]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub(crate) mod api;
pub use api::*;

/// Linux sandbox shared with the Host and the shell provider. It is not public API.
#[cfg(all(feature = "sandbox-linux", target_os = "linux"))]
#[doc(hidden)]
pub mod sandbox_linux;

mod plugins {
    pub(crate) use crate::api;
}
