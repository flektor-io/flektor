//! Rust runtime implementation types.
//!
//! SDK applications should use `Flektor::create` or `Flektor::connect`.

pub use flektor_contracts::domain::context::{Principal, PrincipalKind};
pub use flektor_contracts::ports::{
    EntityHandlerPort, EntityInvocationRequest, EntityInvocationResult as EntityHandlerResult,
};
pub use flektor_host::host::{
    DefinitionLoadClassification, DefinitionLoadError, DefinitionLoader, EngineIdentityOptions,
    ExecutionHandle, FlektorRuntime, LoadedWorkflowDefinition, RegistryEviction,
    RemotePortBridgeConfig, RuntimeConfig, RuntimeProfile, WorkflowCircuitBreakerControl,
    WorkflowRegistryLimits, WorkflowSource,
};

mod builder;

/// Builder for assembling the SDK runtime used by embedded Host applications.
pub use builder::RuntimeBuilder;

#[cfg(feature = "protocol")]
pub use builder::RemoteAuxiliaryPort;
