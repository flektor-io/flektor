//! Generic process, protocol, and WebAssembly hosting for plugin packages.
//!
//! The host owns sidecar lifecycle, invocation-scoped callback authorization, bounded protocol
//! transport, and optional component execution. [`PluginProcessSupervisor`] manages native
//! sidecars, while `ComponentHost` in the optional `wasm` feature loads Wasm components. Registry
//! signatures and package installation are manager responsibilities; connector-specific policy
//! stays in host-injected capability providers.

#[cfg(feature = "plugin-manager")]
pub mod activation;
pub mod host;
pub mod host_client;
pub(crate) mod protocol;
pub mod server;
pub mod supervisor;
pub mod tonic_transport;
#[cfg(unix)]
mod unix_transport;
#[cfg(feature = "plugin-wasm")]
pub mod wasm;

#[doc(hidden)]
#[allow(clippy::absolute_paths)] // Prost and Tonic generate fully qualified paths in this module.
pub mod flektor_plugin_v1 {
    #[cfg(flektor_embedded)]
    include!(concat!(env!("OUT_DIR"), "/flektor.plugin.v1.rs"));
    #[cfg(not(flektor_embedded))]
    tonic::include_proto!("flektor.plugin.v1");
}

pub mod grpc {
    pub use crate::plugin_host::flektor_plugin_v1::{
        ArtifactChunk, ArtifactReadRequest, ArtifactWriteResponse, CapabilityError,
        CapabilityInvocation, CapabilityResult, DescribeRequest, DescribeResponse, ExecuteEvent,
        ExecuteRequest, HandshakeRequest, HandshakeResponse, HealthRequest, HealthResponse,
        PluginHostResolveSecretRequest, ResolveSecretRequest, ResolveSecretResponse, ResumeSignal,
        ShutdownRequest, ShutdownResponse, execute_event, plugin_data_service_client,
        plugin_data_service_server, plugin_host_service_client, plugin_host_service_server,
        plugin_service_client, plugin_service_server,
    };
}

#[cfg(feature = "plugin-manager")]
pub use activation::{
    ActivatedPluginSet, ComponentActivationError, PluginActivation, PluginActivationError,
    PluginActivationSpec,
};
pub use flektor_plugin_sdk::ExecutionMode as ExtensionExecutionMode;
pub use flektor_plugin_sdk::plugin_protocol::{
    ConnectorPackageIdentity, PROTOCOL_NAME, SidecarPackageManifest,
};
pub use host::HostCapabilityProvider as CapabilityProvider;
pub use host::{HostCapabilityProvider, HostSecretResolver, PluginHostSecretServer};
pub use protocol::{
    DescribeRequest, DescribeResponse, ExecuteEvent, ExecuteNodeRequest, ExecuteNodeResponse,
    HandshakeRequest, HandshakeResponse, HealthCheckRequest, HealthCheckResponse,
    MAX_GRPC_MESSAGE_BYTES, MAX_PAYLOAD_BYTES, ProtocolError, ResolveSecretRequest,
    ResolveSecretResponse, ResumeSignal, SIDECAR_ENVELOPE_MARGIN, ShutdownRequest,
    ShutdownResponse,
};
pub use server::{
    PluginSidecarHandler, PluginSidecarServer, SidecarConfig, SidecarLaunchError, SidecarLauncher,
    completed_event, failed_event,
};
pub use supervisor::{
    EnforcementPlatform, HostSecretProvider, PlatformTier, PluginConfig, PluginEnforcement,
    PluginInstanceIdentity, PluginLifecycleStatus, PluginLimits, PluginProcessSupervisor,
    PluginSecurityMode, PluginStatus, PluginTransport, RestartPolicy, SidecarAdmission,
    SidecarTrust, SupervisorConfig, SupervisorError, SupervisorErrorCode,
};
pub use tonic_transport::{LoopbackPluginTransport, LoopbackTransportError};
#[cfg(feature = "plugin-wasm")]
pub use wasm::{
    ComponentExecutor, ComponentHost, LoadedComponent, WasmComponentError, WasmComponentLimits,
    WasmComponentManifest,
};
