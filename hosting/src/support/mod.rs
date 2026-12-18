//! Shared contracts and coordination helpers for private Flektor hosts.

mod capability_binding;
pub use capability_binding::{CapabilityBinding, CapabilityBindingInternal};

#[cfg(feature = "host-support")]
mod admin_audit;
#[cfg(feature = "host-support")]
pub use admin_audit::{HOST_ADMIN_AUDIT_PRODUCER, HOST_ADMIN_AUDIT_SCHEMA, HostAdminAuditStore};

#[cfg(any(feature = "external-execution", feature = "host"))]
pub mod external_execution;

#[cfg(feature = "host-support")]
pub mod host_support;
