//! Private adapter boundary between core operators and the neutral plugin API.
//!
//! Package registration converts neutral descriptors into core catalog entries; invocation
//! adapters preserve execution identity, trace context, cancellation, egress authorization, and
//! typed failure classification. Streaming artifacts are bridged to host-injected core stores
//! with both host-wide and per-operator limits. The core domain does not depend on this module or
//! on plugin hosting implementations.

pub mod execution;
pub mod resources;

mod connector;
mod extension;
mod slot_release;

pub use connector::{
    CapabilityConnectorKey, CoreOperatorBackend, EgressAuthorizerConnectorKey,
    connector_operator_definition, connector_registration, descriptor_to_connector,
    descriptor_to_core, install_connector_package, install_connector_package_with_pin,
};

pub use crate::contracts::ports::{
    BuiltinRegistry, Error, NamedNode, NodeFactory, NodeOperator, NodeRuntime, OperatorDescriptor,
    OperatorRegistration, OperatorRegistry, RuntimePort, RuntimePortSet, RuntimePorts,
};
pub use crate::domain::context::NodeContext;
pub use crate::domain::error::CoreError;
pub use crate::domain::node::{
    NodeDefinition, Operation, Output, ResolvedInput, RunOutcome, SuspendRequest, VariablePatch,
};
pub use crate::domain::state::{StateKey, StateOperation};
pub use crate::domain::utils::Version;
pub use execution::{
    ExtensionExecutionError, ExtensionResult, ExtensionWait, StatePatch, VariablesPatch,
};
pub use extension::{
    ExtensionError, ExtensionExecutionMode, ExtensionManifest, ExtensionRegistry,
    ExtensionStateCompat, FlektorExtension, InstalledExtension,
};
pub use flektor_plugin_sdk::{
    BackendDescriptor, ConfigValidator, ConnectorError, ConnectorOperatorDefinition,
    ConnectorPackage, ConnectorPackageManifest, ExecutionMode, StateCompatibility,
    StaticConnectorPackage,
};
pub use resources::{ExtensionResourceOwner, ExtensionResources};

pub const PLUGIN_API_VERSION: Version = Version::new(1, 0, 0);
