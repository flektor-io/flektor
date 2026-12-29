//! Transport-neutral contracts and APIs for plugins and runtime operators.

/// Canonical transport-neutral contracts for plugin packages, operators, capabilities, and
/// invocation services.
pub use flektor_plugin_sdk as api;
pub use flektor_plugin_sdk::{TypedHandler, TypedOperator};

/// Options of the component project that [`FlektorBuilder::bootstrap`](crate::FlektorBuilder::bootstrap)
/// activates.
#[cfg(all(
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
pub use flektor_host::plugin_manager::ComponentBootstrapOptions;

/// Operator authoring and registration APIs.
#[cfg(feature = "runtime")]
pub mod operators {
    pub use crate::operator::{
        DynOperator, ExecutionMode, FilesystemPermissions, FlektorRuntimeOperators, Operator,
        OperatorArtifact, OperatorBackendCandidate, OperatorContext, OperatorError, OperatorInput,
        OperatorManifest, OperatorOutput, OperatorPackage, OperatorPackageBuilder,
        OperatorPermissions, OperatorRegistry, OperatorRuntime, OperatorSelectionRequest,
        OperatorTrust, PermissionRule, select_backend,
    };
}
