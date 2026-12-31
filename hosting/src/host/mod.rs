//! Host construction, diagnostics, runtime facade, and lifecycle APIs.
//!
//! Host composition binds contract ports to adapters; [`FlektorRuntime`]
//! exposes the resulting workflow registration and execution interface.

pub mod builder;
pub mod config;
pub mod diagnostics;
pub mod host_state;
pub mod observability;
pub mod persistence;
#[doc(hidden)]
pub mod plugin_status;
// The SDK embeds Host construction but does not publish its administrative Host internals.
#[cfg_attr(flektor_host_composition, allow(dead_code))]
pub mod product;
pub mod queue;
mod state;
#[cfg_attr(flektor_host_composition, allow(dead_code))]
pub(crate) mod status;
mod stderr_log_sink;

pub use crate::core_runtime::internal::EngineIdentityOptions;
pub use builder::{
    AdapterBundle, ConnectorAdapter, EventSourceConsumer, HostBuildError, HostBuilder, HostPort,
    RemotePortBridgeConfig,
};
pub use config::{
    AdapterRef, BuiltinsConfig, ConnectorBindingConfig, DecisionTraceConfig, HostConfig,
    LaneBindingConfig, OperationBindingConfig, PortBindingConfig, ProfileBindingConfig,
    RemoteFailurePolicy, RemotePortClass, RemotePortConfig, TrustRootConfig, WorkerBindingConfig,
};
pub use diagnostics::{DiagnosticSeverity, ReadinessDiagnostic};
pub use diagnostics::{HostDiagnostic, HostDiagnosticCode};
pub use host_state::{
    Host, HostError, HostLifecycleState, HostReadiness, HostReadinessHandle, ReadinessReason,
};
pub use observability::ObservabilityBundle;
pub use persistence::PersistenceBundle;
#[doc(hidden)]
pub use plugin_status::{
    HostPluginIdentity, HostPluginPackageStatus, HostPluginState, HostPluginStatusProvider,
    HostPluginStatusSnapshot,
};
pub use product::{
    DefinitionLoadClassification, DefinitionLoadError, DefinitionLoader, ExecutionHandle,
    FlektorRuntime, FlektorRuntimeReadHandle, LoadedWorkflowDefinition, RegistryEviction,
    RuntimeConfig, RuntimeProfile, WorkflowCircuitBreakerControl, WorkflowRegistryLimits,
    WorkflowSource,
};
pub use queue::QueueBundle;
pub use state::{HostMode, OperationKind};
#[doc(hidden)]
pub use stderr_log_sink::StderrLogSink;

pub fn host() -> HostBuilder {
    HostBuilder::new()
}

#[cfg(test)]
mod tests;
