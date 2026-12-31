//! Flektor Host composition, authenticated transport, and provider support.

#![deny(clippy::disallowed_methods)]

extern crate self as flektor_host;

mod support;
pub use support::{CapabilityBinding, CapabilityBindingInternal};

pub mod plugins {
    pub use flektor_plugin_sdk as api;
}

#[cfg(feature = "code")]
pub mod code;
#[cfg(feature = "plugin-host")]
pub mod plugin_host;
#[cfg(feature = "plugin-manager")]
pub mod plugin_manager;
#[cfg(feature = "plugin-host")]
pub mod plugin_runtime;

#[cfg(all(flektor_host_composition, feature = "audit"))]
pub mod business_audit;
#[cfg(flektor_host_composition)]
pub mod host;

#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
mod s3_archive;
#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
pub use s3_archive::S3ArchiveExporter;
#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
mod host_archive;
#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
pub use host_archive::HostArchive;

#[cfg(feature = "external-execution")]
pub use support::external_execution;
#[cfg(feature = "host-support")]
pub use support::host_support;
#[cfg(feature = "coordination-redis")]
pub mod coordination_redis;
#[cfg(all(feature = "identity-oidc", not(target_arch = "wasm32")))]
pub mod identity;
#[cfg(feature = "ingress-http")]
pub mod ingress_http;
#[cfg(feature = "queue-kafka")]
pub mod queue_kafka;

#[cfg(feature = "host-support")]
pub use support::{HOST_ADMIN_AUDIT_PRODUCER, HOST_ADMIN_AUDIT_SCHEMA, HostAdminAuditStore};

#[cfg(feature = "postgres")]
extern crate self as sqlx;
// SQLx macros resolve through `::sqlx`; expose only the types used in Host source and expansions.
#[cfg(feature = "postgres")]
mod sqlx_facade;
#[cfg(feature = "postgres")]
pub(crate) use sqlx_facade::{
    AssertSqlSafe, Connection, Error, PgConnection, PgPool, Postgres, QueryBuilder, Row,
    Transaction, ValueRef, postgres, query, query_as, query_scalar, raw_sql, types,
};
#[cfg(feature = "archive-s3")]
pub mod objects_s3;
#[cfg(any(feature = "host", feature = "secret-env", feature = "secret-file"))]
pub mod secrets;
#[cfg(feature = "postgres")]
pub mod storage_postgres_implementation;

#[cfg(all(feature = "host-support", flektor_host_s3))]
mod snapshot;
#[cfg(all(feature = "host-support", flektor_host_s3))]
pub use snapshot::S3SnapshotArtifactStore;

#[cfg(feature = "protocol")]
pub mod admin;
#[cfg(all(feature = "protocol", feature = "archive-s3"))]
mod archive_control;
#[cfg(all(feature = "protocol", feature = "code"))]
pub mod code_control;
#[cfg(feature = "protocol")]
pub mod embedded_host;
#[cfg(all(feature = "protocol", not(target_arch = "wasm32")))]
pub mod managed_host_process;
#[cfg(all(feature = "protocol", feature = "egress"))]
pub mod remote_definition;

#[cfg(feature = "protocol")]
pub mod transport_impl;

#[cfg(flektor_host_composition)]
#[doc(hidden)]
pub(crate) mod engine_core {
    pub use super::host;
    pub use flektor_runtime::composition::core_package;

    pub(crate) mod internal {
        #[cfg(feature = "protocol")]
        pub use super::host::{
            FlektorRuntime, FlektorRuntimeReadHandle, HostBuilder, HostLifecycleState,
            RemotePortBridgeConfig, WorkflowSource,
        };
        pub use flektor_runtime::composition::internal::*;
    }
}

#[cfg(flektor_host_composition)]
#[doc(hidden)]
pub(crate) use flektor_contracts as contracts;
#[cfg(flektor_host_composition)]
#[doc(hidden)]
pub(crate) use flektor_contracts::domain;
#[cfg(all(feature = "code", test))]
#[doc(hidden)]
pub(crate) use flektor_contracts::domain::workflow::WorkflowRef;
#[cfg(flektor_host_composition)]
#[doc(hidden)]
pub(crate) use flektor_core::application;
#[cfg(flektor_host_composition)]
#[doc(hidden)]
pub(crate) use flektor_core::engine_api;
#[cfg(flektor_host_composition)]
#[doc(hidden)]
pub(crate) use flektor_runtime as core_runtime;
#[cfg(flektor_host_composition)]
#[doc(hidden)]
// These aliases are used by the standalone embedded Host; the SDK assembler keeps the
// composition modules at the crate root and does not need them.
pub(crate) use flektor_runtime::adapters;
#[cfg(feature = "protocol")]
#[doc(hidden)]
pub mod protocol_impl {
    #[cfg(feature = "code")]
    pub use crate::code_control::CodeGrpcService;
    pub use crate::embedded_host;
    pub use crate::embedded_host::{
        EmbeddedControlHost, EmbeddedControlOptions, HostAdminControlBindings,
        ResultReservationWindow,
    };
    #[cfg(feature = "egress")]
    pub use crate::remote_definition;
    #[cfg(feature = "egress")]
    pub use crate::remote_definition::{HttpRemoteResolver, SystemEgressResolver};
    pub use crate::transport_impl::*;
}
