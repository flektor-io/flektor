use std::collections::{BTreeMap, BTreeSet};
use std::env::VarError as EnvVarError;
use std::env::var;
use std::fmt;
use std::io::Error as IoError;
use std::mem;
use std::net::AddrParseError as NetAddrParseError;
use std::net::SocketAddr;
#[cfg(feature = "protocol")]
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::pin::Pin as PinPin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tonic::transport::Error as TransportError;

use crate::plugin_host::flektor_plugin_v1::{ExecuteEvent, ExecuteRequest, execute_event};
use crate::plugin_host::grpc::CapabilityInvocation;
use crate::plugin_host::grpc::plugin_service_server::{PluginService, PluginServiceServer};
use crate::plugin_host::host_client;
#[cfg(feature = "protocol")]
use crate::plugin_host::protocol::CAPABILITY_PROVIDER_FEATURE;
use crate::plugin_host::protocol::{TCP_TRANSPORT_V1, UNIX_TRANSPORT_V1};
#[cfg(unix)]
use crate::plugin_host::unix_transport::{check_peer_uid, socket_owner};
#[cfg(feature = "plugin-wasm")]
use crate::plugin_host::wasm;
use crate::plugin_host::{MAX_GRPC_MESSAGE_BYTES, MAX_PAYLOAD_BYTES, flektor_plugin_v1};
#[cfg(feature = "plugin-wasm")]
use crate::plugin_runtime::InvocationRunner;
use crate::plugin_runtime::{PackageRuntime, RuntimeError};
#[cfg(feature = "protocol")]
use crate::transport_impl::capability_service::{
    CapabilityGrpcService,
    flektor_capability_v1::capability_provider_service_server::CapabilityProviderServiceServer,
};
use async_trait::async_trait;
#[cfg(feature = "protocol")]
use flektor_plugin_sdk::CapabilityProvider;
use flektor_plugin_sdk::plugin_protocol::{ConnectorPackageIdentity, SidecarPackageManifest};
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_FAILED, CapabilityInvoker, CapabilityRequirement, ConnectorError,
    ConnectorErrorKind, ConnectorPackage, ConnectorServices, ConstantTimeToken, DescriptorDigest,
    ExecutionMode, Invocation, OperatorDescriptor, OperatorError, OperatorOutput, ResourceLimits,
    SecretHandleResolver, capability_schema_digests,
};
use serde::Serialize;
use thiserror::Error;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio_stream::Stream;
#[cfg(unix)]
use tokio_stream::StreamExt;
#[cfg(unix)]
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status, transport::Server};

#[expect(
    clippy::needless_pass_by_value,
    reason = "The published API signature takes ownership"
)]
pub fn completed_event(output: OperatorOutput) -> Result<ExecuteEvent, Status> {
    let bytes = serde_json::to_vec(&output.output)
        .map_err(|error| Status::internal(format!("encode operator output: {error}")))?;
    Ok(ExecuteEvent {
        event: Some(execute_event::Event::Complete(bytes)),
    })
}

pub fn failed_event(message: impl Into<String>) -> ExecuteEvent {
    ExecuteEvent {
        event: Some(execute_event::Event::Fail(message.into().into_bytes())),
    }
}

fn map_capability_status(status: &Status) -> OperatorError {
    match status.code() {
        tonic::Code::PermissionDenied | tonic::Code::Unauthenticated => {
            OperatorError::capability_unauthorized("host")
        }
        tonic::Code::FailedPrecondition => OperatorError::capability_schema_incompatible("host"),
        tonic::Code::NotFound => OperatorError::capability_missing("host"),
        _ => OperatorError::capability_provider_failed(status.message()),
    }
}

pub struct SidecarLauncher;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SidecarReleaseMetadata {
    pub manifest: SidecarPackageManifest,
    pub operators: Vec<OperatorDescriptor>,
}

#[derive(Clone)]
pub struct SidecarConfig {
    pub plugin_id: String,
    pub package_version: String,
    pub protocol: String,
    pub auth_token: String,
    pub host_endpoint: Option<String>,
    pub descriptors_json: Vec<u8>,
    pub capabilities: Vec<String>,
    pub execution_mode: ExecutionMode,
}

impl fmt::Debug for SidecarConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SidecarConfig")
            .field("plugin_id", &self.plugin_id)
            .field("package_version", &self.package_version)
            .field("protocol", &self.protocol)
            .field("auth_token", &"[REDACTED]")
            .field("host_endpoint", &self.host_endpoint)
            .field("descriptors_json", &self.descriptors_json)
            .field("capabilities", &self.capabilities)
            .field("execution_mode", &self.execution_mode)
            .finish()
    }
}

impl SidecarConfig {
    #[expect(
        clippy::disallowed_methods,
        reason = "A plugin sidecar process is a composition root and receives its launch contract through the environment."
    )]
    pub fn from_env(
        descriptors_json: Vec<u8>,
        capabilities: Vec<String>,
    ) -> Result<Self, SidecarLaunchError> {
        Ok(Self {
            plugin_id: var("FLEKTOR_PLUGIN_ID")?,
            package_version: var("FLEKTOR_PLUGIN_VERSION").unwrap_or_else(|_| "1.0.0".into()),
            protocol: var("FLEKTOR_PLUGIN_PROTOCOL")?,
            auth_token: var("FLEKTOR_PLUGIN_AUTH_TOKEN")?,
            host_endpoint: var("FLEKTOR_PLUGIN_HOST_ENDPOINT").ok(),
            descriptors_json,
            capabilities,
            execution_mode: ExecutionMode::Grpc,
        })
    }

    pub fn with_execution_mode(mut self, execution_mode: ExecutionMode) -> Self {
        self.execution_mode = execution_mode;
        self
    }

    fn execution_mode_name(&self) -> &'static str {
        match self.execution_mode {
            ExecutionMode::InProcess => "in_process",
            ExecutionMode::Grpc => "grpc",
            ExecutionMode::Wasm => "wasm",
            _ => "unsupported",
        }
    }
}

#[derive(Debug, Error)]
pub enum SidecarLaunchError {
    #[error("missing or invalid sidecar environment: <redacted>")]
    Environment(#[from] EnvVarError),
    #[error("invalid sidecar endpoint: <redacted>")]
    Endpoint(#[from] NetAddrParseError),
    #[error("bind sidecar Unix socket: <redacted>")]
    UnixSocket(#[from] IoError),
    #[error("unsupported sidecar transport or endpoint: <redacted>")]
    UnsupportedTransport,
    #[error("encode operator descriptors: <redacted>")]
    DescriptorEncoding(#[from] serde_json::Error),
    #[error("serve sidecar: <redacted>")]
    Serve(#[from] TransportError),
    #[error("invalid connector package: <redacted>")]
    Package(#[from] ConnectorError),
    #[error("invalid sidecar package manifest: <redacted>")]
    Manifest(String),
    #[error("initialize connector package runtime: <redacted>")]
    Runtime(#[from] RuntimeError),
    #[error("invalid Wasm runner configuration: <redacted>")]
    WasmRunnerConfiguration(String),
    #[error("invalid sidecar capability provider: <redacted>")]
    CapabilityProvider(String),
}

impl SidecarLauncher {
    #[cfg(feature = "plugin-wasm")]
    pub async fn run_wasm_component_from_env() -> Result<(), SidecarLaunchError> {
        wasm::run_wasm_component_from_env().await
    }

    pub fn package_release_metadata<P>(
        package: &P,
    ) -> Result<SidecarReleaseMetadata, SidecarLaunchError>
    where
        P: ConnectorPackage,
    {
        let manifest = Self::package_manifest(package)?;
        let mut operators = package
            .operators()
            .iter()
            .map(|definition| definition.descriptor.clone())
            .collect::<Vec<_>>();
        operators.sort_by(|left, right| left.kind.cmp(&right.kind));
        Ok(SidecarReleaseMetadata {
            manifest,
            operators,
        })
    }

    pub fn package_release_metadata_json<P>(package: &P) -> Result<String, SidecarLaunchError>
    where
        P: ConnectorPackage,
    {
        serde_json::to_string(&Self::package_release_metadata(package)?)
            .map_err(SidecarLaunchError::DescriptorEncoding)
    }

    pub fn package_manifest<P>(package: &P) -> Result<SidecarPackageManifest, SidecarLaunchError>
    where
        P: ConnectorPackage,
    {
        package.validate()?;
        let mut descriptors = package
            .operators()
            .iter()
            .map(|definition| definition.descriptor.clone())
            .collect::<Vec<_>>();
        descriptors.sort_by(|left, right| left.kind.cmp(&right.kind));
        let execution_modes = package
            .manifest()
            .execution_modes
            .iter()
            .map(|mode| match mode {
                ExecutionMode::InProcess => "in_process",
                ExecutionMode::Grpc => "grpc",
                ExecutionMode::Wasm => "wasm",
                _ => "unsupported",
            })
            .map(str::to_owned)
            .collect();
        let manifest = SidecarPackageManifest {
            identity: ConnectorPackageIdentity::new(
                package.manifest().package_id.clone(),
                package.manifest().version.clone(),
            ),
            namespace: package.manifest().namespace.clone(),
            api_version: package.manifest().api_version,
            capabilities: package.manifest().capabilities.iter().cloned().collect(),
            required_services: package.manifest().required_services.clone(),
            permissions: package.manifest().permissions.iter().cloned().collect(),
            execution_modes,
            operator_descriptors_digest: DescriptorDigest::from_descriptors(&descriptors)?
                .as_str()
                .to_owned(),
        };
        manifest.validate().map_err(SidecarLaunchError::Manifest)?;
        Ok(manifest)
    }

    pub async fn run_package_sidecar<P>(package: P) -> Result<(), SidecarLaunchError>
    where
        P: ConnectorPackage,
    {
        serve_from_environment(Self::package_server(&package)?).await
    }

    /// Runs a package that also serves the capabilities its operators require.
    ///
    /// The Host still authorizes every destination and calls `provider` only when the application
    /// registered no provider of its own.
    #[cfg(feature = "protocol")]
    pub async fn run_package_sidecar_with_provider<P>(
        package: P,
        provider: Arc<dyn CapabilityProvider>,
    ) -> Result<(), SidecarLaunchError>
    where
        P: ConnectorPackage,
    {
        serve_from_environment(Self::package_server(&package)?.with_capability_provider(provider)?)
            .await
    }

    fn package_server<P>(
        package: &P,
    ) -> Result<PluginSidecarServer<PackageSidecarHandler>, SidecarLaunchError>
    where
        P: ConnectorPackage,
    {
        let package_manifest = Self::package_manifest(package)?;
        let package_runtime = PackageRuntime::in_process(package)?;
        let descriptors = package
            .operators()
            .iter()
            .map(|definition| definition.descriptor.clone())
            .collect::<Vec<_>>();
        let descriptors_json = DescriptorDigest::canonical_json(&descriptors)?;
        let capabilities = package_manifest
            .capabilities
            .into_iter()
            .chain([
                "describe".into(),
                "execute".into(),
                "streaming-execute".into(),
            ])
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let config = SidecarConfig::from_env(descriptors_json, capabilities)?;
        Ok(PluginSidecarServer::new(
            config.clone(),
            PackageSidecarHandler::new(package_runtime, config),
        ))
    }

    #[cfg(feature = "plugin-wasm")]
    pub(crate) async fn run_package_sidecar_with_runner<P>(
        package: P,
        runner: Arc<dyn InvocationRunner>,
        execution_mode: ExecutionMode,
    ) -> Result<(), SidecarLaunchError>
    where
        P: ConnectorPackage,
    {
        let package_manifest = Self::package_manifest(&package)?;
        let package_runtime = PackageRuntime::with_runner(&package, runner, MAX_PAYLOAD_BYTES)?;
        let descriptors = package
            .operators()
            .iter()
            .map(|definition| definition.descriptor.clone())
            .collect::<Vec<_>>();
        let descriptors_json = DescriptorDigest::canonical_json(&descriptors)?;
        let capabilities = package_manifest
            .capabilities
            .into_iter()
            .chain([
                "describe".into(),
                "execute".into(),
                "streaming-execute".into(),
            ])
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let config = SidecarConfig::from_env(descriptors_json, capabilities)?
            .with_execution_mode(execution_mode);
        if config.plugin_id != package.manifest().package_id
            || config.package_version != package.manifest().version
        {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "runner identity does not match the verified component metadata".into(),
            ));
        }
        serve_from_environment(PluginSidecarServer::new(
            config.clone(),
            PackageSidecarHandler::new(package_runtime, config),
        ))
        .await?;
        Ok(())
    }
}

struct PackageSidecarHandler {
    runtime: PackageRuntime,
    config: SidecarConfig,
}

impl PackageSidecarHandler {
    fn new(runtime: PackageRuntime, config: SidecarConfig) -> Self {
        Self { runtime, config }
    }

    fn failed_runtime_error(
        error: RuntimeError,
    ) -> Result<Vec<flektor_plugin_v1::ExecuteEvent>, Status> {
        let error = match error {
            RuntimeError::Operator(error) => error,
            RuntimeError::OperatorNotRegistered(_) => OperatorError::new(
                "FLEKTOR.OPERATOR.NOT_REGISTERED",
                "external connector operator is unavailable",
            )
            .with_kind(ConnectorErrorKind::NotFound),
            RuntimeError::InvalidPackage(_) => OperatorError::new(
                "FLEKTOR.OPERATOR.PACKAGE_INVALID",
                "external connector package is invalid",
            )
            .with_kind(ConnectorErrorKind::Validation),
            RuntimeError::PayloadLimit => OperatorError::new(
                "FLEKTOR.OPERATOR.PAYLOAD_LIMIT",
                "external connector payload exceeds its limit",
            )
            .with_kind(ConnectorErrorKind::Validation),
        };
        let mut sanitized = OperatorError::new(error.code, "external connector invocation failed")
            .with_kind(error.kind);
        if let Some(retry_after) = error.retry_after_seconds {
            sanitized = sanitized.with_retry_after_seconds(retry_after);
        }
        let payload = serde_json::to_vec(&sanitized)
            .map_err(|_| Status::internal("encode operator failure"))?;
        Ok(vec![flektor_plugin_v1::ExecuteEvent {
            event: Some(execute_event::Event::Fail(payload)),
        }])
    }

    async fn resolved_secrets(
        &self,
        request: &ExecuteRequest,
        organization_id: Option<String>,
    ) -> Result<ResolvedSecrets, Status> {
        if !request.secret_handles.is_empty() && organization_id.is_none() {
            return Err(Status::permission_denied("secret access denied"));
        }
        let mut values = BTreeMap::new();
        let Some(endpoint) = self.config.host_endpoint.as_deref() else {
            if request.secret_handles.is_empty() {
                return Ok(ResolvedSecrets {
                    organization_id,
                    values,
                });
            }
            return Err(Status::permission_denied("secret access denied"));
        };
        for handle in &request.secret_handles {
            let value = host_client::resolve_secret(
                endpoint,
                &self.config.auth_token,
                &self.config.plugin_id,
                &request.invocation_id,
                &request.invocation_token,
                handle,
            )
            .await
            .map_err(|_| Status::permission_denied("secret access denied"))?;
            values.insert(handle.clone(), value);
        }
        Ok(ResolvedSecrets {
            organization_id,
            values,
        })
    }
}

struct ResolvedSecrets {
    organization_id: Option<String>,
    values: BTreeMap<String, Vec<u8>>,
}

impl SecretHandleResolver for ResolvedSecrets {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::capability_unauthorized("secret handle"))
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if self.organization_id.as_deref() != Some(organization) {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        self.values.get(handle).cloned().ok_or_else(|| {
            OperatorError::new(
                "FLEKTOR.SECRET.UNAVAILABLE",
                "requested secret is unavailable",
            )
        })
    }
}

struct DeniedCapabilityInvoker;

#[async_trait]
impl CapabilityInvoker for DeniedCapabilityInvoker {
    async fn invoke(
        &self,
        _capability: &str,
        _input: serde_json::Value,
    ) -> Result<serde_json::Value, OperatorError> {
        Err(OperatorError::capability_missing("host"))
    }
}

struct HostCapabilityInvoker {
    endpoint: String,
    auth_token: String,
    plugin_id: String,
    invocation_id: String,
    invocation_token: String,
    deadline_ms: u64,
    idempotency_key: String,
    hermetic: bool,
    egress_policy_json: Vec<u8>,
    traceparent: String,
    tracestate: String,
    baggage: String,
}

#[async_trait]
impl CapabilityInvoker for HostCapabilityInvoker {
    async fn invoke(
        &self,
        capability: &str,
        input: serde_json::Value,
    ) -> Result<serde_json::Value, OperatorError> {
        let (request_schema_digest, response_schema_digest) = capability_schema_digests(capability)
            .ok_or_else(|| OperatorError::capability_schema_incompatible("host"))?;
        let payload = serde_json::to_vec(&input).map_err(|_| {
            OperatorError::new(
                "CAPABILITY_ENCODE_FAILED",
                "capability input is not encodable",
            )
        })?;
        let response = host_client::invoke_capability(
            &self.endpoint,
            CapabilityInvocation {
                auth_token: self.auth_token.clone(),
                plugin_id: self.plugin_id.clone(),
                invocation_id: self.invocation_id.clone(),
                capability: capability.into(),
                operation: "invoke".into(),
                deadline_ms: self.deadline_ms,
                idempotency_key: self.idempotency_key.clone(),
                content_type: "application/json".into(),
                payload,
                invocation_token: self.invocation_token.clone(),
                hermetic: self.hermetic,
                egress_policy_json: self.egress_policy_json.clone(),
                traceparent: self.traceparent.clone(),
                tracestate: self.tracestate.clone(),
                baggage: self.baggage.clone(),
                request_schema_digest: request_schema_digest.into(),
                response_schema_digest: response_schema_digest.into(),
            },
        )
        .await
        .map_err(|status| map_capability_status(&status))?;
        if let Some(error) = response.error {
            return Err(OperatorError {
                code: if error.code.trim().is_empty() {
                    CAPABILITY_PROVIDER_FAILED.into()
                } else {
                    error.code
                },
                message: if error.message.trim().is_empty() {
                    "host capability failed".into()
                } else {
                    error.message
                },
                kind: if error.retryable {
                    ConnectorErrorKind::Transient
                } else {
                    ConnectorErrorKind::Terminal
                },
                retry_after_seconds: None,
                details: BTreeMap::new(),
            });
        }
        serde_json::from_slice(&response.payload).map_err(|_| {
            OperatorError::new(
                "CAPABILITY_DECODE_FAILED",
                "host capability returned invalid JSON",
            )
        })
    }

    async fn invoke_required(
        &self,
        requirement: &CapabilityRequirement,
        input: serde_json::Value,
    ) -> Result<serde_json::Value, OperatorError> {
        requirement
            .validate()
            .map_err(|error| OperatorError::new("FLEKTOR.CAPABILITY.INVALID", error.to_string()))?;
        let payload = serde_json::to_vec(&input).map_err(|_| {
            OperatorError::new(
                "FLEKTOR.CAPABILITY.INVALID_INPUT",
                "capability input is not encodable",
            )
        })?;
        let response = host_client::invoke_capability(
            &self.endpoint,
            CapabilityInvocation {
                auth_token: self.auth_token.clone(),
                plugin_id: self.plugin_id.clone(),
                invocation_id: self.invocation_id.clone(),
                capability: requirement.name.clone(),
                operation: "invoke".into(),
                deadline_ms: self.deadline_ms,
                idempotency_key: self.idempotency_key.clone(),
                content_type: "application/json".into(),
                payload,
                invocation_token: self.invocation_token.clone(),
                hermetic: self.hermetic,
                egress_policy_json: self.egress_policy_json.clone(),
                traceparent: self.traceparent.clone(),
                tracestate: self.tracestate.clone(),
                baggage: self.baggage.clone(),
                request_schema_digest: requirement.request_schema_digest.clone(),
                response_schema_digest: requirement.response_schema_digest.clone(),
            },
        )
        .await
        .map_err(|status| map_capability_status(&status))?;
        if let Some(error) = response.error {
            return Err(OperatorError::new(
                if error.code.trim().is_empty() {
                    CAPABILITY_PROVIDER_FAILED
                } else {
                    &error.code
                },
                if error.message.trim().is_empty() {
                    "host capability failed"
                } else {
                    &error.message
                },
            )
            .with_kind(if error.retryable {
                ConnectorErrorKind::Transient
            } else {
                ConnectorErrorKind::Terminal
            }));
        }
        serde_json::from_slice(&response.payload).map_err(|_| {
            OperatorError::new(
                "FLEKTOR.CAPABILITY.INVALID_RESPONSE",
                "host capability returned invalid JSON",
            )
        })
    }
}

#[async_trait]
impl PluginSidecarHandler for PackageSidecarHandler {
    async fn execute(
        &self,
        request: flektor_plugin_v1::ExecuteRequest,
    ) -> Result<Vec<flektor_plugin_v1::ExecuteEvent>, Status> {
        let kind = if request.operator_kind.trim().is_empty() {
            self.runtime
                .default_operator_kind()
                .ok_or_else(|| Status::failed_precondition("package has no operators"))?
                .to_owned()
        } else {
            request.operator_kind.clone()
        };
        let input = if request.resolved_input.is_empty() {
            serde_json::Value::Object(Default::default())
        } else {
            serde_json::from_slice(&request.resolved_input).map_err(|error| {
                Status::invalid_argument(format!("resolved input is not JSON: {error}"))
            })?
        };
        let state = if request.extension_state.is_empty() {
            serde_json::Value::Object(Default::default())
        } else {
            serde_json::from_slice(&request.extension_state).map_err(|error| {
                Status::invalid_argument(format!("extension state is not JSON: {error}"))
            })?
        };
        let metadata = if request.redacted_context.is_empty() {
            BTreeMap::new()
        } else {
            serde_json::from_slice(&request.redacted_context).map_err(|error| {
                Status::invalid_argument(format!("redacted context is not a JSON object: {error}"))
            })?
        };
        let organization_id = metadata
            .get("organizationId")
            .and_then(serde_json::Value::as_str)
            .filter(|organization| !organization.is_empty())
            .map(ToOwned::to_owned);
        let resolved_secrets = self
            .resolved_secrets(&request, organization_id.clone())
            .await?;
        let capabilities = self
            .config
            .host_endpoint
            .clone()
            .map(|endpoint| {
                Arc::new(HostCapabilityInvoker {
                    endpoint,
                    auth_token: self.config.auth_token.clone(),
                    plugin_id: self.config.plugin_id.clone(),
                    invocation_id: request.invocation_id.clone(),
                    invocation_token: request.invocation_token.clone(),
                    deadline_ms: request.deadline_ms,
                    idempotency_key: request.idempotency_key.clone(),
                    hermetic: request.hermetic,
                    egress_policy_json: request.egress_policy_json.clone(),
                    traceparent: request.traceparent.clone(),
                    tracestate: request.tracestate.clone(),
                    baggage: request.baggage.clone(),
                }) as Arc<dyn CapabilityInvoker>
            })
            .unwrap_or_else(|| Arc::new(DeniedCapabilityInvoker));
        let services = ConnectorServices {
            deadline: (request.deadline_ms > 0)
                .then(|| Instant::now() + Duration::from_millis(request.deadline_ms)),
            limits: ResourceLimits {
                max_payload_bytes: MAX_PAYLOAD_BYTES,
                ..ResourceLimits::default()
            },
            secrets: Arc::new(resolved_secrets),
            capabilities,
            ..ConnectorServices::default()
        };
        let output = self
            .runtime
            .execute(Invocation {
                operation_kind: kind,
                schema_version: request.schema_version.max(1),
                execution_id: request.execution_id,
                invocation_id: request.invocation_id,
                node_id: request.node_id,
                attempt: request.attempt,
                idempotency_key: request.idempotency_key,
                input,
                state,
                metadata,
                traceparent: request.traceparent,
                tracestate: request.tracestate,
                baggage: request.baggage,
                hermetic: request.hermetic,
                egress_policy_json: request.egress_policy_json,
                secret_handles: request.secret_handles,
                services,
                ..Invocation::default()
            })
            .await;
        match output {
            Ok(output) => Ok(vec![completed_event(output)?]),
            Err(error) => Self::failed_runtime_error(error),
        }
    }
}

#[async_trait]
pub trait PluginSidecarHandler: Send + Sync + 'static {
    async fn execute(
        &self,
        request: flektor_plugin_v1::ExecuteRequest,
    ) -> Result<Vec<flektor_plugin_v1::ExecuteEvent>, Status>;

    async fn resolve_secret(
        &self,
        _request: flektor_plugin_v1::ResolveSecretRequest,
    ) -> Result<Vec<u8>, Status> {
        Err(Status::permission_denied(
            "this sidecar does not provide host secret resolution",
        ))
    }
}

pub struct PluginSidecarServer<H> {
    config: SidecarConfig,
    handler: Arc<H>,
    auth_token: ConstantTimeToken,
    #[cfg(feature = "protocol")]
    capability_service: Option<AssertUnwindSafe<CapabilityGrpcService>>,
}

impl<H: PluginSidecarHandler> PluginSidecarServer<H> {
    pub fn new(mut config: SidecarConfig, handler: H) -> Self {
        let auth_token = ConstantTimeToken::new(mem::take(&mut config.auth_token));
        Self {
            config,
            handler: Arc::new(handler),
            auth_token,
            #[cfg(feature = "protocol")]
            capability_service: None,
        }
    }

    #[cfg(feature = "protocol")]
    fn with_capability_provider(
        mut self,
        provider: Arc<dyn CapabilityProvider>,
    ) -> Result<Self, SidecarLaunchError> {
        let service = CapabilityGrpcService::new(provider)
            .map_err(SidecarLaunchError::CapabilityProvider)?
            .with_constant_time_token(self.auth_token.clone());
        self.capability_service = Some(AssertUnwindSafe(service));
        self.config
            .capabilities
            .push(CAPABILITY_PROVIDER_FEATURE.into());
        Ok(self)
    }

    #[cfg_attr(
        not(feature = "protocol"),
        expect(
            unused_mut,
            reason = "Only the protocol feature adds a second service."
        )
    )]
    pub async fn serve(mut self, address: SocketAddr) -> Result<(), TransportError> {
        #[cfg(feature = "protocol")]
        let capability_service = self.capability_service.take();
        let service = PluginServiceServer::new(self)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
        let router = Server::builder().add_service(service);
        #[cfg(feature = "protocol")]
        let router =
            router.add_optional_service(capability_service.map(|AssertUnwindSafe(service)| {
                CapabilityProviderServiceServer::new(service)
                    .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
                    .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            }));
        router.serve(address).await
    }

    #[cfg(unix)]
    async fn serve_unix(self, path: &Path) -> Result<(), SidecarLaunchError> {
        let listener = UnixListener::bind(path)?;
        let expected_peer_uid = socket_owner(path)?;
        let service = PluginServiceServer::new(self)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
        let incoming =
            UnixListenerStream::new(listener).filter_map(move |connection| match connection {
                Ok(stream) if check_peer_uid(&stream, expected_peer_uid).is_ok() => {
                    Some(Ok(stream))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            });
        Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await?;
        Ok(())
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "A plugin sidecar process is a composition root and receives its launch contract through the environment."
)]
async fn serve_from_environment<H: PluginSidecarHandler>(
    server: PluginSidecarServer<H>,
) -> Result<(), SidecarLaunchError> {
    let endpoint = var("FLEKTOR_PLUGIN_ENDPOINT")?;
    let transport = var("FLEKTOR_PLUGIN_TRANSPORT").unwrap_or_else(|_| "tcp".into());
    match transport.as_str() {
        "tcp" => {
            let address: SocketAddr = endpoint.parse()?;
            server.serve(address).await?;
        }
        "unix" => {
            let path = endpoint
                .strip_prefix("unix:")
                .ok_or(SidecarLaunchError::UnsupportedTransport)?;
            if !Path::new(path).is_absolute() || path.as_bytes().contains(&0) {
                return Err(SidecarLaunchError::UnsupportedTransport);
            }
            #[cfg(unix)]
            server.serve_unix(Path::new(path)).await?;
            #[cfg(not(unix))]
            return Err(SidecarLaunchError::UnsupportedTransport);
        }
        _ => return Err(SidecarLaunchError::UnsupportedTransport),
    }
    Ok(())
}

#[tonic::async_trait]
impl<H: PluginSidecarHandler> PluginService for PluginSidecarServer<H> {
    async fn handshake(
        &self,
        request: Request<flektor_plugin_v1::HandshakeRequest>,
    ) -> Result<Response<flektor_plugin_v1::HandshakeResponse>, Status> {
        let request = request.into_inner();
        self.authenticate(&request.auth_token)?;
        if request.protocol != self.config.protocol {
            return Err(Status::failed_precondition("plugin protocol mismatch"));
        }
        Ok(Response::new(flektor_plugin_v1::HandshakeResponse {
            plugin_id: self.config.plugin_id.clone(),
            protocol: self.config.protocol.clone(),
            version: self.config.package_version.clone(),
            capabilities: self.config.capabilities.clone(),
            nonce: request.nonce,
            execution_mode: self.config.execution_mode_name().into(),
            supported_transports: vec![TCP_TRANSPORT_V1.into(), UNIX_TRANSPORT_V1.into()],
        }))
    }

    async fn describe(
        &self,
        request: Request<flektor_plugin_v1::DescribeRequest>,
    ) -> Result<Response<flektor_plugin_v1::DescribeResponse>, Status> {
        let request = request.into_inner();
        self.authenticate(&request.auth_token)?;
        let descriptors: Vec<serde_json::Value> =
            serde_json::from_slice(&self.config.descriptors_json)
                .map_err(|_| Status::failed_precondition("plugin descriptors are invalid"))?;
        let descriptors_sha256 = DescriptorDigest::from_descriptors(&descriptors)
            .map_err(|_| Status::failed_precondition("plugin descriptors are invalid"))?;
        Ok(Response::new(flektor_plugin_v1::DescribeResponse {
            package_id: self.config.plugin_id.clone(),
            package_version: self.config.package_version.clone(),
            operator_descriptors_json: self.config.descriptors_json.clone(),
            descriptors_sha256: descriptors_sha256.as_str().to_owned(),
        }))
    }

    type ExecuteStream =
        PinPin<Box<dyn Stream<Item = Result<ExecuteEvent, Status>> + Send + 'static>>;

    async fn execute(
        &self,
        request: Request<ExecuteRequest>,
    ) -> Result<Response<Self::ExecuteStream>, Status> {
        let request = request.into_inner();
        self.authenticate(&request.auth_token)?;
        let events = self.handler.execute(request).await?;
        Ok(Response::new(Box::pin(tokio_stream::iter(
            events.into_iter().map(Ok),
        ))))
    }

    async fn health(
        &self,
        request: Request<flektor_plugin_v1::HealthRequest>,
    ) -> Result<Response<flektor_plugin_v1::HealthResponse>, Status> {
        self.authenticate(&request.into_inner().auth_token)?;
        Ok(Response::new(flektor_plugin_v1::HealthResponse {
            ready: true,
            message: "ready".into(),
        }))
    }

    async fn resolve_secret(
        &self,
        request: Request<flektor_plugin_v1::ResolveSecretRequest>,
    ) -> Result<Response<flektor_plugin_v1::ResolveSecretResponse>, Status> {
        let request = request.into_inner();
        self.authenticate(&request.auth_token)?;
        Ok(Response::new(flektor_plugin_v1::ResolveSecretResponse {
            value: self.handler.resolve_secret(request).await?,
        }))
    }

    async fn shutdown(
        &self,
        request: Request<flektor_plugin_v1::ShutdownRequest>,
    ) -> Result<Response<flektor_plugin_v1::ShutdownResponse>, Status> {
        self.authenticate(&request.into_inner().auth_token)?;
        Ok(Response::new(flektor_plugin_v1::ShutdownResponse {
            accepted: true,
            message: "shutdown accepted by host supervisor".into(),
        }))
    }
}

impl<H> PluginSidecarServer<H> {
    fn authenticate(&self, actual: &str) -> Result<(), Status> {
        if !self.auth_token.matches(actual) {
            return Err(Status::unauthenticated("invalid plugin launch token"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::plugin_host::server::{
        Arc, PackageSidecarHandler, PluginSidecarServer, SidecarConfig, SidecarLauncher,
        async_trait, flektor_plugin_v1,
    };
    use crate::plugin_runtime::{PackageRuntime, RuntimeError};
    use flektor_plugin_sdk::{
        ConnectorErrorKind, ConnectorOperatorDefinition, ConnectorPackageManifest, EffectClass,
        EffectDeclaration, ExecutionMode, OperatorDescriptor, OperatorError, OperatorHandler,
        OperatorRegistration, StaticConnectorPackage,
    };
    use flektor_plugin_sdk::{Invocation, OperatorOutput};
    use serde_json::Value;

    struct Echo;
    #[async_trait]
    impl OperatorHandler for Echo {
        async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
            Ok(OperatorOutput {
                output: invocation.input,
                ..Default::default()
            })
        }
    }

    fn package() -> StaticConnectorPackage {
        let mut descriptor = OperatorDescriptor {
            kind: "TEST.OPERATOR:RUN".into(),
            schema_version: 1,
            effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
            ..Default::default()
        };
        descriptor
            .config_schema
            .insert("type".into(), serde_json::json!("object"));
        descriptor
            .output_schema
            .insert("type".into(), serde_json::json!("object"));
        StaticConnectorPackage::new(
            ConnectorPackageManifest::new("test.operator", "test.operator", "1.0.0"),
            vec![ConnectorOperatorDefinition::in_process(
                OperatorRegistration::new(descriptor, Arc::new(Echo)),
            )],
        )
    }

    #[test]
    fn package_manifest_contains_wire_identity_and_descriptor_digest() {
        // Arrange
        let package = package();

        // Act
        let manifest = SidecarLauncher::package_manifest(&package).unwrap();

        // Assert
        assert_eq!(manifest.identity.package_id, "test.operator");
        assert_eq!(manifest.execution_modes, vec!["in_process"]);
        assert!(manifest.operator_descriptors_digest.starts_with("sha256:"));
    }

    #[test]
    fn release_metadata_contains_provider_manifest_and_sorted_descriptors() {
        // Arrange
        let package = package();

        // Act
        let encoded = SidecarLauncher::package_release_metadata_json(&package).unwrap();
        let document: Value = serde_json::from_str(&encoded).unwrap();

        // Assert
        assert_eq!(
            document["manifest"]["identity"]["packageId"],
            "test.operator"
        );
        assert_eq!(document["operators"][0]["kind"], "TEST.OPERATOR:RUN");
        assert_eq!(document["operators"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn plugin_sidecar_rejects_mismatched_launch_token() {
        // Arrange
        let config = SidecarConfig {
            plugin_id: "test.operator".into(),
            package_version: "1.0.0".into(),
            protocol: "flektor.plugin.v1".into(),
            auth_token: "test-token".into(),
            host_endpoint: None,
            descriptors_json: Vec::new(),
            capabilities: Vec::new(),
            execution_mode: ExecutionMode::Grpc,
        };
        let handler = PackageSidecarHandler::new(
            PackageRuntime::in_process(&package()).unwrap(),
            config.clone(),
        );
        let server = PluginSidecarServer::new(config, handler);

        // Act
        let result = server.authenticate("test-tokeX");

        // Assert
        assert_eq!(result.unwrap_err().code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn sidecar_config_debug_redacts_auth_token() {
        // Arrange
        let config = SidecarConfig {
            plugin_id: "test.operator".into(),
            package_version: "1.0.0".into(),
            protocol: "flektor.plugin.v1".into(),
            auth_token: "sensitive-token".into(),
            host_endpoint: None,
            descriptors_json: Vec::new(),
            capabilities: Vec::new(),
            execution_mode: ExecutionMode::Grpc,
        };

        // Act
        let debug = format!("{config:?}");

        // Assert
        assert!(!debug.contains("sensitive-token"));
    }

    #[test]
    fn package_sidecar_failure_event_preserves_classification_and_redacts_payload() {
        // Arrange
        let failure = OperatorError::new("ACME.CONNECTOR.RETRY", "sensitive endpoint")
            .with_kind(ConnectorErrorKind::Transient)
            .with_retry_after_seconds(2);

        // Act
        let events = PackageSidecarHandler::failed_runtime_error(RuntimeError::Operator(failure))
            .expect("failure event should encode");
        let Some(flektor_plugin_v1::execute_event::Event::Fail(payload)) =
            events.first().and_then(|event| event.event.clone())
        else {
            panic!("failure event should contain a fail payload");
        };
        let error: OperatorError = serde_json::from_slice(&payload).expect("failure should decode");

        // Assert
        assert_eq!(error.code, "ACME.CONNECTOR.RETRY");
        assert_eq!(error.kind, ConnectorErrorKind::Transient);
        assert_eq!(error.retry_after_seconds, Some(2));
        assert_eq!(error.message, "external connector invocation failed");
        assert!(error.details.is_empty());
    }

    #[tokio::test]
    async fn package_sidecar_requires_host_endpoint_for_secret_handles() {
        let config = SidecarConfig {
            plugin_id: "test.operator".into(),
            package_version: "1.0.0".into(),
            protocol: "flektor.plugin.v1".into(),
            auth_token: "token".into(),
            host_endpoint: None,
            descriptors_json: Vec::new(),
            capabilities: Vec::new(),
            execution_mode: ExecutionMode::Grpc,
        };
        let handler =
            PackageSidecarHandler::new(PackageRuntime::in_process(&package()).unwrap(), config);
        let missing_scope = handler
            .resolved_secrets(
                &flektor_plugin_v1::ExecuteRequest {
                    secret_handles: vec!["TOKEN".into()],
                    ..Default::default()
                },
                None,
            )
            .await;
        assert_eq!(
            missing_scope.err().map(|error| error.code()),
            Some(tonic::Code::PermissionDenied)
        );

        let result = handler
            .resolved_secrets(
                &flektor_plugin_v1::ExecuteRequest {
                    secret_handles: vec!["TOKEN".into()],
                    ..Default::default()
                },
                Some("test-org".into()),
            )
            .await;

        assert_eq!(
            result.err().map(|error| error.code()),
            Some(tonic::Code::PermissionDenied)
        );
    }

    #[tokio::test]
    async fn package_sidecar_allows_secret_free_invocations_without_host_endpoint() {
        let config = SidecarConfig {
            plugin_id: "test.operator".into(),
            package_version: "1.0.0".into(),
            protocol: "flektor.plugin.v1".into(),
            auth_token: "token".into(),
            host_endpoint: None,
            descriptors_json: Vec::new(),
            capabilities: Vec::new(),
            execution_mode: ExecutionMode::Grpc,
        };
        let handler =
            PackageSidecarHandler::new(PackageRuntime::in_process(&package()).unwrap(), config);
        let result = handler
            .resolved_secrets(&flektor_plugin_v1::ExecuteRequest::default(), None)
            .await;

        assert!(result.is_ok());
    }
}
