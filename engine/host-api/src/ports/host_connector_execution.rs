//! Host-approved execution metadata for connector operations.

use crate::domain::runtime::ChangeClass;
use crate::ports::runtime::ConnectorKey;

pub const DEFAULT_DATAFRAME_MAX_THREADS: u64 = 256;

/// Resource class used to classify a connector ceiling in runtime configuration metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostConnectorCeilingClass {
    Time,
    ResourceProtection,
}

/// A compile-time approved connector ceiling and its non-extensible hard policy bound.
///
/// The Host ships this catalog as part of its trusted composition. Providers and installed plugin
/// descriptors cannot add entries or raise the maximum. The runtime consumes these records to
/// validate the generic `connectors.<id>.<field>` configuration map.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostConnectorCeilingDescriptor {
    path: &'static str,
    minimum: u64,
    default: u64,
    maximum: u64,
    change_class: ChangeClass,
    class: HostConnectorCeilingClass,
}

impl HostConnectorCeilingDescriptor {
    #[must_use]
    pub const fn path(self) -> &'static str {
        self.path
    }

    #[must_use]
    pub const fn minimum(self) -> u64 {
        self.minimum
    }

    #[must_use]
    pub const fn default(self) -> u64 {
        self.default
    }

    #[must_use]
    pub const fn maximum(self) -> u64 {
        self.maximum
    }

    #[must_use]
    pub const fn change_class(self) -> ChangeClass {
        self.change_class
    }

    #[must_use]
    pub const fn class(self) -> HostConnectorCeilingClass {
        self.class
    }
}

macro_rules! ceiling {
    ($connector:literal, $field:literal, $default:expr, $minimum:expr, $maximum:expr, $change:expr, $class:expr) => {
        HostConnectorCeilingDescriptor {
            path: concat!("connectors.", $connector, ".", $field),
            minimum: $minimum,
            default: $default,
            maximum: $maximum,
            change_class: $change,
            class: $class,
        }
    };
}

/// Fixed Host-approved ceilings used by all built-in connector descriptors.
///
/// This is intentionally a compiled catalog rather than provider-authored metadata: a connector
/// can be configured below these bounds, but it cannot register a new bound or increase one.
pub const HOST_CONNECTOR_CEILING_DESCRIPTORS: &[HostConnectorCeilingDescriptor] = &[
    ceiling!(
        "flektor-docker",
        "maxTimeoutMs",
        300_000,
        1,
        300_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-docker",
        "maxOutputBytes",
        64 * 1024 * 1024,
        1_024,
        64 * 1024 * 1024,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-shell",
        "maxTimeoutMs",
        300_000,
        1,
        300_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-shell",
        "maxOutputBytes",
        64 * 1024 * 1024,
        1_024,
        64 * 1024 * 1024,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-kubernetes",
        "maxTimeoutMs",
        300_000,
        1,
        300_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-kubernetes",
        "maxLogBytes",
        8 * 1024 * 1024,
        1_024,
        8 * 1024 * 1024,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-ssh",
        "maxTimeoutMs",
        300_000,
        1,
        300_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-s3",
        "maxTimeoutMs",
        300_000,
        1,
        300_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-s3",
        "maxBytes",
        512 * 1024 * 1024,
        1_024,
        512 * 1024 * 1024,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-http",
        "maxTimeoutMs",
        120_000,
        1,
        120_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-http",
        "maxBytes",
        512 * 1024 * 1024,
        1_024,
        512 * 1024 * 1024,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-sql",
        "maxTimeoutMs",
        30_000,
        1,
        300_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-sql",
        "maxRows",
        100_000,
        1,
        1_000_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-sql",
        "maxBytes",
        64 * 1024 * 1024,
        1_024,
        512 * 1024 * 1024,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-sql",
        "maxConnections",
        10,
        1,
        1_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-cache",
        "maxTimeoutMs",
        30_000,
        1,
        300_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-cache",
        "maxRows",
        100_000,
        1,
        1_000_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-cache",
        "maxBytes",
        64 * 1024 * 1024,
        1_024,
        512 * 1024 * 1024,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-cache",
        "maxConnections",
        10,
        1,
        1_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-dataframe",
        "maxTimeoutMs",
        30_000,
        1,
        300_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-dataframe",
        "maxRows",
        100_000,
        1,
        1_000_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-dataframe",
        "maxBytes",
        64 * 1024 * 1024,
        1_024,
        512 * 1024 * 1024,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-dataframe",
        "maxConnections",
        10,
        1,
        1_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-dataframe",
        "maxThreads",
        DEFAULT_DATAFRAME_MAX_THREADS,
        1,
        DEFAULT_DATAFRAME_MAX_THREADS,
        ChangeClass::Restart,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-data-plane",
        "maxTimeoutMs",
        30_000,
        1,
        300_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::Time
    ),
    ceiling!(
        "flektor-data-plane",
        "maxRows",
        100_000,
        1,
        1_000_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-data-plane",
        "maxBytes",
        64 * 1024 * 1024,
        1_024,
        512 * 1024 * 1024,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
    ceiling!(
        "flektor-data-plane",
        "maxConnections",
        10,
        1,
        1_000,
        ChangeClass::Immediate,
        HostConnectorCeilingClass::ResourceProtection
    ),
];

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::HOST_CONNECTOR_CEILING_DESCRIPTORS;

    #[test]
    fn approved_connector_ceilings_have_unique_paths_and_bounded_defaults() {
        let mut paths = BTreeSet::new();
        for descriptor in HOST_CONNECTOR_CEILING_DESCRIPTORS {
            assert!(descriptor.path().starts_with("connectors."));
            assert!(descriptor.minimum() <= descriptor.default());
            assert!(descriptor.default() <= descriptor.maximum());
            assert!(paths.insert(descriptor.path()));
        }
    }
}

/// Identifies a Host-approved connector operation that participates in external execution
/// reservation and journal handling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostJournaledOperation {
    pub connector: &'static str,
}

/// Supplies trusted execution metadata for an operation registered with the Host.
///
/// Provider-authored descriptors do not implement this contract. The Host owns the source and
/// decides which operations receive reservation and journal services.
pub trait HostConnectorExecutionCatalog: Send + Sync {
    fn journaled_operation(&self, operation: &str) -> Option<HostJournaledOperation>;
}

pub struct HostConnectorExecutionCatalogConnectorKey;

impl ConnectorKey for HostConnectorExecutionCatalogConnectorKey {
    type Port = dyn HostConnectorExecutionCatalog;

    const NAME: &'static str = "host_connector_execution_catalog";
}
