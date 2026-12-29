use std::collections::BTreeSet;
#[cfg(feature = "plugin-manager")]
use std::env::consts::ARCH as EnvConstsARCH;
use std::env::temp_dir as EnvTempDir;
use std::fs;
use std::fs::read as FsRead;
use std::future::pending as FuturePending;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(windows)]
use std::process::Command as StdCommand;
#[cfg(unix)]
use std::process::Stdio as ProcessStdio;
use std::process::id as ProcessId;
use std::slice::from_ref as SliceFromRef;
use std::sync::OnceLock as SyncOnceLock;
use std::time::{SystemTime, UNIX_EPOCH};
#[cfg(unix)]
use tokio::process::Command as ProcessCommand;
#[cfg(windows)]
use tokio::process::Command as TokioCommand;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
#[cfg(feature = "plugin-manager")]
use flektor_plugin_sdk::VerifiedPluginInstall;
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL,
    CAPABILITY_REQUEST_SCHEMA_DIGEST, CAPABILITY_RESPONSE_SCHEMA_DIGEST, CapabilityDescriptor,
    CapabilityProviderCatalog, CapabilityProviderIdentity, CapabilitySecretMode,
    ComponentExecutionPolicy,
};
use flektor_plugin_sdk::{ConstantTimeToken, DescriptorDigest};
#[cfg(feature = "plugin-manager")]
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::sync::Notify;

#[cfg(windows)]
use super::inherit_system_root;
use super::{
    DescribeRequest, DescribeResponse, HandshakeRequest, HandshakeResponse, HealthCheckRequest,
    HealthCheckResponse, PROTOCOL_NAME, ProtocolError, ResolveSecretRequest, ResolveSecretResponse,
    ShutdownRequest, ShutdownResponse,
};
#[cfg(feature = "plugin-manager")]
use crate::plugin_host::supervisor::COMPONENT_RUNNER_PACKAGE_ID;
use crate::plugin_host::supervisor::PluginLifecycleStatus;
use crate::plugin_host::supervisor::private_root::PrivateRoot;
use crate::plugin_host::supervisor::{
    Arc, CapabilityInvocation, CapabilityResult, Duration, DurationMs, EnforcementPlatform,
    EnforcementStatus, ExecuteEvent, ExecuteNodeRequest, ExecuteNodeResponse,
    HostCapabilityProvider, HostSecretProvider, PathBuf, PlatformTier, PluginConfig,
    PluginHostResolveSecretRequest, PluginLimits, PluginProcessSupervisor, PluginSecurityMode,
    PluginTransport, ProcessLifecycle, RestartPolicy, SidecarAdmission, SidecarTrust, StdMutex,
    SupervisorConfig, SupervisorError, SupervisorErrorCode, authorize_secret_request,
    capability_uses_egress, prepare_plugin_files, transition,
};

fn test_tempdir(label: &str) -> PathBuf {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_nanos();
    let path = EnvTempDir().join(format!("flektor-{label}-{}-{unique}", ProcessId()));
    fs::create_dir_all(&path).expect("temporary directory");
    path
}

struct DescriptorCapabilityProvider {
    catalog: CapabilityProviderCatalog,
}

#[async_trait]
impl HostCapabilityProvider for DescriptorCapabilityProvider {
    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        self.catalog.capability(capability)
    }

    async fn invoke(
        &self,
        _request: CapabilityInvocation,
    ) -> Result<CapabilityResult, tonic::Status> {
        Err(tonic::Status::unavailable("test provider"))
    }
}

#[test]
fn provider_catalog_egress_metadata_is_required_for_each_capability() {
    let descriptor = |name: &str, egress| CapabilityDescriptor {
        name: name.into(),
        operation: "invoke".into(),
        descriptor_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        label: "test".into(),
        description: "test capability".into(),
        owner: "test".into(),
        package_id: "test-provider".into(),
        request_schema: "request.json".into(),
        response_schema: "response.json".into(),
        request_schema_digest:
            "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        response_schema_digest:
            "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        secrets: CapabilitySecretMode::None,
        egress,
        awaits_external: false,
        retryable: false,
        cancellable: true,
        max_payload_bytes: 1024,
        digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        permissions: Default::default(),
        idempotency: "none".into(),
        redaction: "none".into(),
        persistence: "none".into(),
    };
    let provider = DescriptorCapabilityProvider {
        catalog: CapabilityProviderCatalog {
            protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
            contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
            provider: CapabilityProviderIdentity {
                id: "test-provider".into(),
                version: "1.0.0".into(),
            },
            capabilities: vec![descriptor("custom.lookup.v1", true)],
        },
    };
    assert!(capability_uses_egress(Some(&provider), "custom.lookup.v1"));
    assert!(capability_uses_egress(
        Some(&provider),
        "custom.unregistered.v1"
    ));
    assert!(capability_uses_egress(None, "custom.lookup.v1"));

    let provider = DescriptorCapabilityProvider {
        catalog: CapabilityProviderCatalog {
            protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
            contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
            provider: CapabilityProviderIdentity {
                id: "test-provider".into(),
                version: "1.0.0".into(),
            },
            capabilities: vec![descriptor("flektor.http.request.v1", false)],
        },
    };
    assert!(!capability_uses_egress(
        Some(&provider),
        "flektor.http.request.v1"
    ));
}

#[derive(Clone, Copy)]
enum TransportMode {
    Blocking,
    Error,
    InvalidResponse,
    InvalidStream,
    Success,
}

#[derive(Clone, Copy)]
enum HealthMode {
    Blocking,
    Error,
    Ready,
    Unready,
}

#[derive(Clone)]
struct TestTransport {
    mode: TransportMode,
    started: Arc<Notify>,
    release: Arc<Notify>,
    requests: Arc<StdMutex<Vec<ExecuteNodeRequest>>>,
}

impl TestTransport {
    fn new(mode: TransportMode) -> Self {
        Self {
            mode,
            started: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            requests: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    fn record(&self, request: ExecuteNodeRequest) {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(request);
        self.started.notify_one();
    }

    fn last_request(&self) -> ExecuteNodeRequest {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .last()
            .cloned()
            .expect("transport received a request")
    }

    fn request_count(&self) -> usize {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    async fn wait_if_blocking(&self) {
        if matches!(self.mode, TransportMode::Blocking) {
            self.release.notified().await;
        }
    }
}

#[async_trait]
impl PluginTransport for TestTransport {
    async fn handshake(
        &self,
        _request: HandshakeRequest,
    ) -> Result<HandshakeResponse, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("Handshake"))
    }

    async fn execute(
        &self,
        request: ExecuteNodeRequest,
    ) -> Result<ExecuteNodeResponse, SupervisorError> {
        self.record(request);
        self.wait_if_blocking().await;
        match self.mode {
            TransportMode::Error => Err(SupervisorError::Transport("transport failed".into())),
            TransportMode::InvalidResponse => Ok(ExecuteNodeResponse::default()),
            TransportMode::Blocking | TransportMode::Success => Ok(ExecuteNodeResponse {
                complete: Some(Vec::new()),
                ..Default::default()
            }),
            TransportMode::InvalidStream => Ok(ExecuteNodeResponse::default()),
        }
    }

    async fn execute_stream(
        &self,
        request: ExecuteNodeRequest,
    ) -> Result<Vec<ExecuteEvent>, SupervisorError> {
        self.record(request);
        self.wait_if_blocking().await;
        match self.mode {
            TransportMode::Error => Err(SupervisorError::Transport("transport failed".into())),
            TransportMode::InvalidStream => Ok(vec![ExecuteEvent::default()]),
            TransportMode::Blocking | TransportMode::Success => Ok(vec![ExecuteEvent {
                complete: Some(Vec::new()),
                ..Default::default()
            }]),
            TransportMode::InvalidResponse => Ok(vec![ExecuteEvent::default()]),
        }
    }

    async fn health(
        &self,
        _request: HealthCheckRequest,
    ) -> Result<HealthCheckResponse, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("Health"))
    }
}

struct HealthTransport {
    mode: HealthMode,
}

#[async_trait]
impl PluginTransport for HealthTransport {
    async fn handshake(
        &self,
        _request: HandshakeRequest,
    ) -> Result<HandshakeResponse, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("Handshake"))
    }

    async fn execute(
        &self,
        _request: ExecuteNodeRequest,
    ) -> Result<ExecuteNodeResponse, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("Execute"))
    }

    async fn execute_stream(
        &self,
        _request: ExecuteNodeRequest,
    ) -> Result<Vec<ExecuteEvent>, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("ExecuteStream"))
    }

    async fn health(
        &self,
        _request: HealthCheckRequest,
    ) -> Result<HealthCheckResponse, SupervisorError> {
        match self.mode {
            HealthMode::Blocking => FuturePending().await,
            HealthMode::Error => Err(SupervisorError::Transport("health failed".into())),
            HealthMode::Ready => Ok(HealthCheckResponse {
                ready: true,
                message: "ready".into(),
            }),
            HealthMode::Unready => Ok(HealthCheckResponse {
                ready: false,
                message: "unready".into(),
            }),
        }
    }
}

struct LifecycleTransport {
    descriptor_digest: String,
}

impl LifecycleTransport {
    fn valid() -> Self {
        let digest = DescriptorDigest::from_descriptors(&Vec::<serde_json::Value>::new())
            .expect("empty descriptor digest");
        Self {
            descriptor_digest: digest.as_str().into(),
        }
    }
}

#[async_trait]
impl PluginTransport for LifecycleTransport {
    async fn handshake(
        &self,
        request: HandshakeRequest,
    ) -> Result<HandshakeResponse, SupervisorError> {
        Ok(HandshakeResponse {
            plugin_id: "test.plugin".into(),
            protocol: PROTOCOL_NAME.into(),
            version: request.package_version,
            capabilities: request.required_features,
            nonce: request.nonce,
            execution_mode: "grpc".into(),
            supported_transports: vec!["tcp.v1".into()],
        })
    }

    async fn execute(
        &self,
        _request: ExecuteNodeRequest,
    ) -> Result<ExecuteNodeResponse, SupervisorError> {
        Ok(ExecuteNodeResponse {
            complete: Some(Vec::new()),
            ..Default::default()
        })
    }

    async fn health(
        &self,
        _request: HealthCheckRequest,
    ) -> Result<HealthCheckResponse, SupervisorError> {
        Ok(HealthCheckResponse {
            ready: true,
            message: "ready".into(),
        })
    }

    async fn resolve_secret(
        &self,
        request: ResolveSecretRequest,
    ) -> Result<ResolveSecretResponse, SupervisorError> {
        Ok(ResolveSecretResponse {
            value: request.handle.into_bytes(),
        })
    }

    async fn describe(
        &self,
        request: DescribeRequest,
    ) -> Result<DescribeResponse, SupervisorError> {
        let descriptors = b"[]".to_vec();
        Ok(DescribeResponse {
            package_id: request.package_id,
            package_version: request.package_version,
            descriptors_sha256: self.descriptor_digest.clone(),
            operator_descriptors_json: descriptors,
        })
    }

    async fn shutdown(
        &self,
        _request: ShutdownRequest,
    ) -> Result<ShutdownResponse, SupervisorError> {
        Ok(ShutdownResponse {
            accepted: true,
            message: "stopped".into(),
        })
    }
}

struct BlockingHandshakeTransport {
    started: Notify,
}

#[async_trait]
impl PluginTransport for BlockingHandshakeTransport {
    async fn handshake(
        &self,
        _request: HandshakeRequest,
    ) -> Result<HandshakeResponse, SupervisorError> {
        self.started.notify_one();
        FuturePending().await
    }

    async fn execute(
        &self,
        _request: ExecuteNodeRequest,
    ) -> Result<ExecuteNodeResponse, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("Execute"))
    }

    async fn execute_stream(
        &self,
        _request: ExecuteNodeRequest,
    ) -> Result<Vec<ExecuteEvent>, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("ExecuteStream"))
    }

    async fn health(
        &self,
        _request: HealthCheckRequest,
    ) -> Result<HealthCheckResponse, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("Health"))
    }
}

struct TestSecretProvider;

#[async_trait]
impl HostSecretProvider for TestSecretProvider {
    async fn resolve(&self, handle: &str) -> Result<Vec<u8>, SupervisorError> {
        Ok(format!("resolved:{handle}").into_bytes())
    }
}

struct TestCapabilityProvider;

#[async_trait]
impl HostCapabilityProvider for TestCapabilityProvider {
    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        static DESCRIPTOR: SyncOnceLock<CapabilityDescriptor> = SyncOnceLock::new();
        let descriptor = DESCRIPTOR.get_or_init(|| CapabilityDescriptor {
            name: "test.capability".into(),
            operation: "invoke".into(),
            descriptor_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
            label: "test".into(),
            description: "non-egress test capability".into(),
            owner: "test".into(),
            package_id: "test-provider".into(),
            request_schema: "request.json".into(),
            response_schema: "response.json".into(),
            request_schema_digest: format!("sha256:{}", "0".repeat(64)),
            response_schema_digest: format!("sha256:{}", "0".repeat(64)),
            secrets: CapabilitySecretMode::None,
            egress: false,
            awaits_external: false,
            retryable: false,
            cancellable: true,
            max_payload_bytes: 1024,
            digest: format!("sha256:{}", "0".repeat(64)),
            permissions: Default::default(),
            idempotency: "none".into(),
            redaction: "none".into(),
            persistence: "none".into(),
        });
        (descriptor.name == capability).then_some(descriptor)
    }

    async fn invoke(
        &self,
        request: CapabilityInvocation,
    ) -> Result<CapabilityResult, tonic::Status> {
        Ok(CapabilityResult {
            content_type: request.content_type,
            payload: request.payload,
            error: None,
        })
    }
}

#[cfg(unix)]
fn test_executable() -> PathBuf {
    ["/usr/bin/yes", "/bin/yes"]
        .into_iter()
        .map(PathBuf::from)
        .find(|path| path.exists())
        .expect("yes executable")
}

/// Builds a program that stays alive without arguments; Windows ships no console equivalent.
#[cfg(windows)]
fn test_executable() -> PathBuf {
    static EXECUTABLE: SyncOnceLock<PathBuf> = SyncOnceLock::new();
    EXECUTABLE
        .get_or_init(|| {
            let root = test_tempdir("idle-sidecar");
            let source = root.join("idle.rs");
            let executable = root.join("idle.exe");
            fs::write(&source, "fn main() { loop { std::thread::park(); } }")
                .expect("write idle program");
            let status = StdCommand::new("rustc")
                .arg(&source)
                .arg("-o")
                .arg(&executable)
                .status()
                .expect("run rustc");
            assert!(status.success(), "rustc must build the idle program");
            executable
        })
        .clone()
}

#[cfg(unix)]
#[cfg(feature = "plugin-manager")]
fn verified_sidecar_fixture() -> (PathBuf, PathBuf) {
    let root = test_tempdir("verified-sidecar-fixture");
    let executable = root.join("sidecar-fixture.sh");
    fs::write(&executable, "#!/bin/sh\nexec /usr/bin/tail -f /dev/null\n")
        .expect("write sidecar fixture");
    let mut permissions = fs::metadata(&executable)
        .expect("sidecar fixture metadata")
        .permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&executable, permissions).expect("make sidecar fixture executable");
    (executable, root)
}

#[cfg(feature = "plugin-manager")]
fn test_target_triple() -> String {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    return format!("{}-unknown-linux-gnu", EnvConstsARCH);
    #[cfg(all(target_os = "linux", target_env = "musl"))]
    return format!("{}-unknown-linux-musl", EnvConstsARCH);
    #[cfg(all(target_os = "linux", not(any(target_env = "gnu", target_env = "musl"))))]
    return format!("{}-unknown-linux-unsupported", EnvConstsARCH);
    #[cfg(target_os = "macos")]
    return format!("{}-apple-darwin", EnvConstsARCH);
    #[cfg(all(target_os = "windows", target_env = "msvc"))]
    return format!("{}-pc-windows-msvc", EnvConstsARCH);
    #[cfg(all(target_os = "windows", target_env = "gnu"))]
    return format!("{}-pc-windows-gnu", EnvConstsARCH);
    #[cfg(all(
        target_os = "windows",
        not(any(target_env = "msvc", target_env = "gnu"))
    ))]
    return format!("{}-pc-windows-unsupported", EnvConstsARCH);
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    format!("{}-unknown", EnvConstsARCH)
}

#[cfg(feature = "plugin-manager")]
#[test]
fn verified_native_target_matching_includes_platform_abi() {
    // Arrange
    let plugin = PluginConfig::new("test.plugin", PathBuf::from("verified-sidecar"));
    let matching_target = test_target_triple();
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    let mismatched_target = format!("{}-unknown-linux-musl", EnvConstsARCH);
    #[cfg(all(target_os = "linux", target_env = "musl"))]
    let mismatched_target = format!("{}-unknown-linux-gnu", EnvConstsARCH);
    #[cfg(target_os = "macos")]
    let mismatched_target = format!("{}-unknown-linux-gnu", EnvConstsARCH);
    #[cfg(all(target_os = "windows", target_env = "msvc"))]
    let mismatched_target = format!("{}-pc-windows-gnu", EnvConstsARCH);
    #[cfg(all(target_os = "windows", target_env = "gnu"))]
    let mismatched_target = format!("{}-pc-windows-msvc", EnvConstsARCH);
    #[cfg(all(target_os = "linux", not(any(target_env = "gnu", target_env = "musl"))))]
    let mismatched_target = format!("{}-unknown-linux-gnu", EnvConstsARCH);
    #[cfg(all(
        target_os = "windows",
        not(any(target_env = "msvc", target_env = "gnu"))
    ))]
    let mismatched_target = format!("{}-pc-windows-msvc", EnvConstsARCH);

    // Act
    let matching_is_accepted = plugin.target_matches_host(&matching_target);
    let mismatched_is_rejected = plugin.target_matches_host(&mismatched_target);

    // Assert
    assert!(matching_is_accepted);
    assert!(!mismatched_is_rejected);
}

#[cfg(feature = "plugin-manager")]
#[test]
fn verified_wasm_runner_binds_guest_identity_and_metadata_to_the_component_receipt() {
    // Arrange
    let root = test_tempdir("verified-wasm-runner");
    let runner_path = root.join("component-runner");
    let component_path = root.join("guest.component.wasm");
    let component_digest = "sha256:component";
    let descriptor_digest = format!("sha256:{}", "c".repeat(64));
    let runner_receipt = VerifiedPluginInstall::from_verified_package(
        runner_path.clone(),
        "sha256:runner-executable".into(),
        format!("sha256:{}", "d".repeat(64)),
        COMPONENT_RUNNER_PACKAGE_ID.into(),
        "1.0.0".into(),
        test_target_triple(),
        "sha256:runner-artifact".into(),
    );
    let component_receipt = VerifiedPluginInstall::from_verified_package(
        component_path.clone(),
        component_digest.into(),
        descriptor_digest.clone(),
        "acme.wasm-connector".into(),
        "2.3.4".into(),
        "wasm32-wasi".into(),
        "sha256:component-artifact".into(),
    );
    let metadata = json!({
        "packageId": "acme.wasm-connector",
        "packageVersion": "2.3.4",
        "componentPath": component_path,
        "componentSha256": component_digest,
        "descriptorSha256": descriptor_digest,
        "descriptors": [],
        "capabilities": [],
        "permissions": [],
    })
    .to_string();

    // Act
    let config = PluginConfig::new("acme.wasm-connector", runner_path)
        .with_verified_wasm_runner(
            runner_receipt,
            component_receipt,
            &component_path,
            metadata.clone(),
        )
        .expect("verified Wasm runner config");

    // Assert
    assert_eq!(config.trust(), SidecarTrust::VerifiedConsented);
    assert_eq!(config.sha256.as_deref(), Some("sha256:runner-executable"));
    assert_eq!(
        config.execution_policy,
        Some(ComponentExecutionPolicy::TrustedNative)
    );
    assert!(
        SidecarAdmission::check(
            &config,
            PluginSecurityMode::EnforceSha256,
            PlatformTier::TrustedOnly,
        )
        .is_ok()
    );
    assert_eq!(
        config
            .environment
            .get("FLEKTOR_PLUGIN_VERSION")
            .map(String::as_str),
        Some("2.3.4")
    );
    assert_eq!(
        config
            .environment
            .get("FLEKTOR_WASM_RUNNER_METADATA")
            .map(String::as_str),
        Some(metadata.as_str())
    );
    assert_eq!(
        config
            .verified_identity()
            .map(|identity| identity.package_id()),
        Some("acme.wasm-connector")
    );
    assert_eq!(
        config
            .verified_runner_identity()
            .map(|identity| identity.package_id()),
        Some(COMPONENT_RUNNER_PACKAGE_ID)
    );
}

#[cfg(feature = "plugin-manager")]
#[test]
fn verified_wasm_runner_rejects_metadata_that_disagrees_with_the_install_receipt() {
    // Arrange
    let root = test_tempdir("mismatched-wasm-runner");
    let runner_path = root.join("component-runner");
    let component_path = root.join("guest.component.wasm");
    let runner_receipt = VerifiedPluginInstall::from_verified_package(
        runner_path.clone(),
        "sha256:runner-executable".into(),
        format!("sha256:{}", "d".repeat(64)),
        COMPONENT_RUNNER_PACKAGE_ID.into(),
        "1.0.0".into(),
        test_target_triple(),
        "sha256:runner-artifact".into(),
    );
    let component_receipt = VerifiedPluginInstall::from_verified_package(
        component_path.clone(),
        "sha256:component".into(),
        format!("sha256:{}", "c".repeat(64)),
        "acme.wasm-connector".into(),
        "2.3.4".into(),
        "wasm32-wasi".into(),
        "sha256:component-artifact".into(),
    );
    let metadata = json!({
        "packageId": "acme.wasm-connector",
        "packageVersion": "2.3.4",
        "componentPath": component_path,
        "componentSha256": "sha256:other-component",
        "descriptorSha256": format!("sha256:{}", "c".repeat(64)),
    })
    .to_string();

    // Act
    let result = PluginConfig::new("acme.wasm-connector", runner_path).with_verified_wasm_runner(
        runner_receipt,
        component_receipt,
        &component_path,
        metadata,
    );

    // Assert
    assert!(matches!(result, Err(SupervisorError::InvalidConfig(_))));
}

fn test_supervisor(timeout: Duration) -> PluginProcessSupervisor {
    let mut secret_permissions = BTreeSet::new();
    secret_permissions.insert("TOKEN".into());
    secret_permissions.insert("NEW_TOKEN".into());
    let limits = PluginLimits {
        request_timeout: DurationMs(timeout.as_millis() as u64),
        ..Default::default()
    };
    let mut plugin = PluginConfig::new("test.plugin", test_executable());
    plugin.limits = limits;
    plugin.restart = RestartPolicy {
        max_restarts: 5,
        backoff: DurationMs(0),
    };
    plugin.capabilities = vec!["test.capability".into(), "flektor.http.request.v1".into()];
    plugin.secret_permissions = secret_permissions;
    let config = SupervisorConfig {
        plugins: vec![plugin],
    };
    PluginProcessSupervisor::new_with_security_mode(
        config,
        [test_executable()],
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    )
    .expect("test supervisor")
}

async fn running_supervisor(timeout: Duration) -> PluginProcessSupervisor {
    let supervisor = test_supervisor(timeout);
    supervisor.start().await.expect("start test supervisor");
    supervisor.mark_test_ready("test.plugin").await;
    supervisor
}

#[cfg(feature = "plugin-manager")]
fn verified_plugin_config(id: &str, version: &str, executable: PathBuf) -> PluginConfig {
    let executable_digest = format!(
        "sha256:{}",
        hex::encode(Sha256::digest(
            fs::read(&executable).expect("read executable")
        ))
    );
    let artifact_digest = format!("sha256:{}", hex::encode(Sha256::digest(version.as_bytes())));
    let descriptors = DescriptorDigest::from_descriptors(&Vec::<serde_json::Value>::new())
        .expect("empty descriptor digest");
    let install = VerifiedPluginInstall::from_verified_package(
        executable.clone(),
        executable_digest,
        descriptors.as_str().into(),
        id.into(),
        version.into(),
        test_target_triple(),
        artifact_digest,
    );
    PluginConfig::new(id, executable)
        .with_verified_install(install)
        .expect("verified install proof")
        .with_execution_policy(ComponentExecutionPolicy::TrustedNative)
}

#[cfg(feature = "plugin-manager")]
#[tokio::test]
async fn verified_versions_have_distinct_instance_addresses_and_ambiguous_package_ids_fail_closed()
{
    // Arrange
    let executable = test_executable();
    let first = verified_plugin_config("test.plugin", "1.2.3", executable.clone());
    let second = verified_plugin_config("test.plugin", "2.0.0", executable.clone());
    assert_eq!(
        first
            .environment
            .get("FLEKTOR_PLUGIN_VERSION")
            .map(String::as_str),
        Some("1.2.3")
    );
    assert_eq!(
        second
            .environment
            .get("FLEKTOR_PLUGIN_VERSION")
            .map(String::as_str),
        Some("2.0.0")
    );
    let supervisor = PluginProcessSupervisor::new(
        SupervisorConfig {
            plugins: vec![first, second],
        },
        [executable],
    )
    .expect("versions have unique package identities");

    // Act
    let identities = supervisor.instance_identities();
    let ambiguous_status = supervisor.status("test.plugin").await;
    let first_status = supervisor.status(identities[0].instance_id()).await;
    let second_status = supervisor.status(identities[1].instance_id()).await;

    // Assert
    assert_eq!(identities.len(), 2);
    assert_eq!(identities[0].package_version, "1.2.3");
    assert_eq!(identities[1].package_version, "2.0.0");
    assert_eq!(
        identities[0].host_instance_id,
        identities[1].host_instance_id
    );
    assert_ne!(identities[0].instance_id(), identities[1].instance_id());
    assert_eq!(ambiguous_status.state, PluginLifecycleStatus::Failed);
    assert_eq!(first_status.state, PluginLifecycleStatus::Stopped);
    assert_eq!(second_status.state, PluginLifecycleStatus::Stopped);
}

#[tokio::test]
async fn startup_failure_rolls_back_every_process_started_by_the_host() {
    // Arrange
    let root = test_tempdir("startup-rollback");
    let missing = root.join("missing-sidecar");
    let mut first = PluginConfig::new("first.plugin", test_executable());
    first.working_directory = Some(root.clone());
    let mut second = PluginConfig::new("second.plugin", missing.clone());
    second.working_directory = Some(root.clone());
    let supervisor = PluginProcessSupervisor::new_with_security_mode(
        SupervisorConfig {
            plugins: vec![first, second],
        },
        [test_executable(), missing],
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    )
    .expect("valid supervisor");

    // Act
    let result = supervisor.start().await;
    let first_status = supervisor.status("first.plugin").await;
    let second_status = supervisor.status("second.plugin").await;
    let process_count = supervisor.processes.lock().await.len();

    // Assert
    assert!(matches!(result, Err(SupervisorError::MissingExecutable(_))));
    assert_eq!(first_status.state, PluginLifecycleStatus::Stopped);
    assert_eq!(second_status.state, PluginLifecycleStatus::Failed);
    assert_eq!(process_count, 0);
    fs::remove_dir_all(root).expect("cleanup test root");
}

#[tokio::test]
async fn lifecycle_status_exposes_starting_healthy_and_stopped_states() {
    // Arrange
    let supervisor = test_supervisor(Duration::from_secs(1));

    // Act
    supervisor.start().await.expect("start sidecar");
    let starting = supervisor.status("test.plugin").await;
    supervisor.mark_test_ready("test.plugin").await;
    let healthy = supervisor.status("test.plugin").await;
    supervisor
        .stop(Duration::from_secs(1))
        .await
        .expect("stop sidecar");
    let stopped = supervisor.status("test.plugin").await;

    // Assert
    assert_eq!(starting.state, PluginLifecycleStatus::Starting);
    assert_eq!(healthy.state, PluginLifecycleStatus::Healthy);
    assert_eq!(stopped.state, PluginLifecycleStatus::Stopped);
}

#[cfg(all(feature = "plugin-manager", unix))]
#[tokio::test]
async fn host_runs_two_verified_versions_under_distinct_instance_identities() {
    // Arrange
    let (executable, root) = verified_sidecar_fixture();
    let first = verified_plugin_config("test.plugin", "1.2.3", executable.clone());
    let second = verified_plugin_config("test.plugin", "2.0.0", executable.clone());
    let supervisor = PluginProcessSupervisor::new(
        SupervisorConfig {
            plugins: vec![first, second],
        },
        [executable],
    )
    .expect("same package versions have unique identities");

    // Act
    supervisor.start().await.expect("start both versions");
    let identities = supervisor.instance_identities();
    let first_token = supervisor
        .launch_token(identities[0].instance_id())
        .await
        .expect("first generation token");
    let second_token = supervisor
        .launch_token(identities[1].instance_id())
        .await
        .expect("second generation token");
    let statuses = [
        supervisor.status(identities[0].instance_id()).await,
        supervisor.status(identities[1].instance_id()).await,
    ];
    let working_directories = supervisor
        .processes
        .lock()
        .await
        .values()
        .map(|entry| entry.working_directory.clone())
        .collect::<BTreeSet<_>>();
    supervisor
        .stop(Duration::from_secs(1))
        .await
        .expect("stop both versions");
    fs::remove_dir_all(root).expect("cleanup sidecar fixture");

    // Assert
    assert_eq!(identities.len(), 2);
    assert_eq!(identities[0].package_version, "1.2.3");
    assert_eq!(identities[1].package_version, "2.0.0");
    assert_eq!(
        identities[0].host_instance_id,
        identities[1].host_instance_id
    );
    assert_ne!(identities[0].instance_id(), identities[1].instance_id());
    assert_ne!(first_token, second_token);
    assert_eq!(working_directories.len(), 2);
    assert!(
        statuses
            .iter()
            .all(|status| status.state == PluginLifecycleStatus::Starting)
    );
}

#[cfg(all(feature = "plugin-manager", unix))]
#[test]
fn launch_directory_name_executable_path_and_record_do_not_contain_the_launch_token() {
    // Arrange
    let (executable, root) = verified_sidecar_fixture();
    let bytes = fs::read(&executable).expect("read sidecar fixture");
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(&bytes)));
    let launch_token = "launch-token-sentinel";
    let instance_id = "sidecar-instance-id";
    let private_root = PrivateRoot::open(Some(&root)).expect("verified working directory root");

    // Act
    let prepared = prepare_plugin_files(
        "test.plugin",
        &executable,
        Some(&digest),
        &private_root,
        instance_id,
        SliceFromRef(&executable),
        PluginSecurityMode::EnforceSha256,
    )
    .expect("prepare verified sidecar");
    let record = json!({
        "executable": &prepared.executable,
        "working_directory": &prepared.working_directory,
    })
    .to_string();
    let working_directory = prepared.working_directory.to_string_lossy().into_owned();
    let executable_path = prepared.executable.to_string_lossy().into_owned();
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert!(!working_directory.contains(launch_token));
    assert!(!executable_path.contains(launch_token));
    assert!(!record.contains(launch_token));
    assert!(record.contains("verified-plugin"));
}

#[cfg(unix)]
#[tokio::test]
async fn stopping_the_host_does_not_terminate_an_external_process() {
    // Arrange
    let executable = test_executable();
    let mut remote = ProcessCommand::new(&executable)
        .stdout(ProcessStdio::null())
        .spawn()
        .expect("start external process");
    let supervisor = running_supervisor(Duration::from_secs(1)).await;

    // Act
    supervisor
        .stop(Duration::from_secs(1))
        .await
        .expect("stop owned sidecar");
    let external_status = remote.try_wait().expect("query external process");
    let _ = remote.start_kill();
    let _ = remote.wait().await;

    // Assert
    assert!(external_status.is_none());
}

#[test]
fn sidecar_policy_from_json_config_cannot_claim_verified_consented_outside_development_mode() {
    // Arrange
    let config = r#"{"plugins":[{"id":"test.plugin","executable":"/bin/true","trust":"verifiedConsented"}]}"#;

    // Act
    let production_result = SupervisorConfig::from_json(config);
    let development_config = SupervisorConfig::from_json_with_security_mode(
        config,
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    );

    // Assert
    assert!(matches!(
        production_result,
        Err(SupervisorError::ManualVerifiedTrust)
    ));
    assert_eq!(
        development_config.expect("development config").plugins[0].trust(),
        SidecarTrust::Untrusted
    );
}

#[tokio::test]
async fn sidecar_policy_rejects_untrusted_before_process_listener_or_directory_creation_on_trusted_only_platforms()
 {
    // Arrange
    let root = test_tempdir("trusted-only-rejection");
    let working_directory = root.join("working");
    let mut plugin = PluginConfig::new("test.plugin", root.join("missing-sidecar"));
    plugin.working_directory = Some(working_directory.clone());
    let supervisor = PluginProcessSupervisor::new_with_platform(
        SupervisorConfig {
            plugins: vec![plugin],
        },
        [root.join("missing-sidecar")],
        PluginSecurityMode::EnforceSha256,
        EnforcementPlatform::for_tests(PlatformTier::TrustedOnly),
    )
    .expect("valid config");

    // Act
    let result = supervisor.start().await;

    // Assert
    let error = result.expect_err("untrusted sidecar must be rejected");
    assert_eq!(
        error.code(),
        Some(SupervisorErrorCode::UntrustedSidecarUnsupported)
    );
    assert_eq!(
        error.code().map(SupervisorErrorCode::as_str),
        Some("PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED")
    );
    assert_eq!(error.classification(), Some("unavailable"));
    assert!(error.is_terminal());
    assert!(supervisor.processes.lock().await.is_empty());
    assert!(!working_directory.exists());
    fs::remove_dir_all(root).expect("cleanup test root");
}

#[test]
fn sidecar_policy_keeps_untrusted_admission_on_full_enforcement_platforms() {
    // Arrange
    let plugin = PluginConfig::new("test.plugin", PathBuf::from("unavailable-sidecar"));

    // Act
    let result = SidecarAdmission::check(
        &plugin,
        PluginSecurityMode::EnforceSha256,
        PlatformTier::Full,
    );

    // Assert
    assert!(result.is_ok());
}

#[test]
fn isolated_policy_rejects_unsupported_platform_even_in_development_mode() {
    // Arrange
    let plugin = PluginConfig::new("test.plugin", PathBuf::from("unavailable-sidecar"))
        .with_execution_policy(ComponentExecutionPolicy::Isolated);

    // Act
    let result = SidecarAdmission::check(
        &plugin,
        PluginSecurityMode::AllowUnverifiedInDevelopment,
        PlatformTier::TrustedOnly,
    );

    // Assert
    assert!(matches!(
        result,
        Err(SupervisorError::CapabilityUnavailable(_))
    ));
}

#[test]
fn trusted_native_policy_requires_manager_verified_consent() {
    // Arrange
    let plugin = PluginConfig::new("test.plugin", PathBuf::from("unavailable-sidecar"))
        .with_execution_policy(ComponentExecutionPolicy::TrustedNative);

    // Act
    let result = SidecarAdmission::check(
        &plugin,
        PluginSecurityMode::AllowUnverifiedInDevelopment,
        PlatformTier::TrustedOnly,
    );

    // Assert
    assert!(matches!(
        result,
        Err(SupervisorError::UntrustedSidecarUnsupported { .. })
    ));
}

#[test]
fn execution_policy_defaults_to_isolation_except_for_explicit_development_mode() {
    // Arrange
    let plugin = PluginConfig::new("test.plugin", PathBuf::from("unavailable-sidecar"));

    // Act
    let production_requires_isolation =
        plugin.requires_isolation(PluginSecurityMode::EnforceSha256);
    let development_requires_isolation =
        plugin.requires_isolation(PluginSecurityMode::AllowUnverifiedInDevelopment);

    // Assert
    assert!(production_requires_isolation);
    assert!(!development_requires_isolation);
}

#[cfg(feature = "plugin-manager")]
#[test]
fn trusted_native_policy_rejects_hermetic_invocations_before_authorization() {
    // Arrange
    let executable = test_executable();
    let plugin = verified_plugin_config("test.plugin", "1.0.0", executable.clone());
    let supervisor = PluginProcessSupervisor::new(
        SupervisorConfig {
            plugins: vec![plugin],
        },
        [executable],
    )
    .expect("valid trusted-native configuration");
    let instance_id = supervisor.instance_identities()[0].instance_id().to_owned();
    let mut invocation = request("hermetic-native", &[], &[]);
    invocation.hermetic = true;

    // Act
    let result = supervisor.begin_invocation(&instance_id, &invocation);
    let no_invocation_authorization = supervisor
        .active_invocations
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .is_empty();

    // Assert
    assert!(matches!(
        result,
        Err(SupervisorError::CapabilityUnavailable(_))
    ));
    assert!(no_invocation_authorization);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn isolated_sidecar_fails_closed_before_spawn_when_kernel_enforcement_is_unavailable() {
    // Arrange
    let executable = test_executable();
    let working_directory = test_tempdir("isolated-startup");
    let digest = format!(
        "sha256:{}",
        hex::encode(Sha256::digest(
            fs::read(&executable).expect("read executable")
        ))
    );
    let mut plugin = PluginConfig::new("isolated.plugin", executable.clone())
        .with_execution_policy(ComponentExecutionPolicy::Isolated);
    plugin.sha256 = Some(digest);
    plugin.working_directory = Some(working_directory.clone());
    let supervisor = PluginProcessSupervisor::new(
        SupervisorConfig {
            plugins: vec![plugin],
        },
        [executable],
    )
    .expect("isolated supervisor");

    // Act
    let start = supervisor.start().await;
    let process_count_before_stop = supervisor.processes.lock().await.len();
    let enforcement = supervisor.enforcement("isolated.plugin").ok();
    let stop = supervisor.stop(Duration::from_secs(1)).await;
    let process_count_after_stop = supervisor.processes.lock().await.len();
    let lifecycle = supervisor.status("isolated.plugin").await.state;
    // A rejected start hands its directory to the blocking pool, so the removal ends later.
    let directories_removed = TimeTimeout(Duration::from_secs(5), async {
        while fs::read_dir(&working_directory)
            .expect("working directory root")
            .count()
            > 0
        {
            TaskYieldNow().await;
        }
    })
    .await;
    fs::remove_dir_all(&working_directory).expect("remove test root");

    // Assert
    assert!(stop.is_ok());
    assert_eq!(process_count_after_stop, 0);
    assert!(directories_removed.is_ok());
    match start {
        Err(SupervisorError::CapabilityUnavailable(_)) => {
            assert_eq!(process_count_before_stop, 0);
            assert_eq!(lifecycle, PluginLifecycleStatus::Failed);
        }
        Ok(()) => {
            assert_eq!(process_count_before_stop, 1);
            assert_eq!(
                enforcement.map(|value| value.environment),
                Some(EnforcementStatus::Enforced)
            );
            assert_eq!(lifecycle, PluginLifecycleStatus::Stopped);
        }
        Err(error) => panic!("isolated start returned an unexpected error: {error}"),
    }
}

#[test]
fn sidecar_policy_keeps_development_mode_for_untrusted_sidecars_on_trusted_only_platforms() {
    // Arrange
    let plugin = PluginConfig::new("test.plugin", PathBuf::from("unavailable-sidecar"));

    // Act
    let result = SidecarAdmission::check(
        &plugin,
        PluginSecurityMode::AllowUnverifiedInDevelopment,
        PlatformTier::TrustedOnly,
    );

    // Assert
    assert!(result.is_ok());
    assert_eq!(plugin.trust(), SidecarTrust::Untrusted);
}

#[test]
#[cfg(feature = "plugin-manager")]
fn sidecar_policy_admits_verified_consent_on_trusted_only_platforms() {
    // Arrange
    let executable = PathBuf::from("verified-sidecar");
    let descriptor_digest = DescriptorDigest::from_descriptors(&Vec::<serde_json::Value>::new())
        .expect("empty descriptor digest");
    let install = VerifiedPluginInstall::from_verified_package(
        executable.clone(),
        "sha256:verified-digest".into(),
        descriptor_digest.as_str().into(),
        "test.plugin".into(),
        "1.2.3".into(),
        test_target_triple(),
        "sha256:artifact".into(),
    );
    let plugin = PluginConfig::new("test.plugin", executable)
        .with_verified_install(install)
        .expect("verified executable binding")
        .with_execution_policy(ComponentExecutionPolicy::TrustedNative);

    // Act
    let result = SidecarAdmission::check(
        &plugin,
        PluginSecurityMode::EnforceSha256,
        PlatformTier::TrustedOnly,
    );

    // Assert
    assert!(result.is_ok());
    assert_eq!(plugin.trust(), SidecarTrust::VerifiedConsented);
}

#[test]
#[cfg(feature = "plugin-manager")]
fn verified_install_requires_a_signed_descriptor_digest() {
    // Arrange
    let executable = PathBuf::from("verified-sidecar");
    let install = VerifiedPluginInstall::from_verified_install(
        executable.clone(),
        "sha256:verified-digest".into(),
    );

    // Act
    let result = PluginConfig::new("test.plugin", executable).with_verified_install(install);

    // Assert
    assert!(
        matches!(result, Err(SupervisorError::InvalidConfig(message)) if message.contains("descriptor digest"))
    );
}

#[tokio::test]
#[cfg(all(feature = "plugin-manager", unix))]
async fn sidecar_policy_accepts_verified_consent_with_an_explicit_trusted_only_tier() {
    // Arrange
    let (executable, root) = verified_sidecar_fixture();
    let digest = format!(
        "sha256:{}",
        hex::encode(Sha256::digest(
            fs::read(&executable).expect("read executable")
        ))
    );
    let descriptor_digest = DescriptorDigest::from_descriptors(&Vec::<serde_json::Value>::new())
        .expect("empty descriptor digest");
    let verified_install = VerifiedPluginInstall::from_verified_package(
        executable.clone(),
        digest,
        descriptor_digest.as_str().into(),
        "test.plugin".into(),
        "1.2.3".into(),
        test_target_triple(),
        "sha256:artifact".into(),
    );
    let plugin = PluginConfig::new("test.plugin", executable.clone())
        .with_verified_install(verified_install)
        .expect("verified executable binding")
        .with_execution_policy(ComponentExecutionPolicy::TrustedNative);
    let supervisor = PluginProcessSupervisor::new_with_platform(
        SupervisorConfig {
            plugins: vec![plugin],
        },
        [executable],
        PluginSecurityMode::EnforceSha256,
        EnforcementPlatform::for_tests(PlatformTier::TrustedOnly),
    )
    .expect("valid config");
    let transport = LifecycleTransport::valid();

    // Act
    supervisor.start().await.expect("start verified sidecar");
    supervisor
        .handshake(
            "test.plugin",
            &transport,
            HandshakeRequest {
                protocol: PROTOCOL_NAME.into(),
                host_version: "host".into(),
                package_id: "test.plugin".into(),
                package_version: "1.2.3".into(),
                nonce: "nonce".into(),
                required_features: Vec::new(),
            },
        )
        .await
        .expect("handshake");
    supervisor
        .describe(
            "test.plugin",
            &transport,
            DescribeRequest {
                package_id: "test.plugin".into(),
                package_version: "1.2.3".into(),
            },
        )
        .await
        .expect("describe");
    supervisor
        .mark_capabilities_verified("test.plugin")
        .await
        .expect("capabilities verified");
    supervisor
        .mark_ready("test.plugin")
        .await
        .expect("trusted-only readiness");
    let status = supervisor.status("test.plugin").await;
    let enforcement = supervisor
        .enforcement("test.plugin")
        .expect("enforcement state");
    supervisor
        .stop(Duration::from_secs(1))
        .await
        .expect("stop sidecar");
    fs::remove_dir_all(root).expect("cleanup sidecar fixture");

    // Assert
    assert_eq!(status.state, PluginLifecycleStatus::Running);
    assert_eq!(status.tier, PlatformTier::TrustedOnly);
    assert_eq!(enforcement.tier, PlatformTier::TrustedOnly);
    assert_eq!(enforcement.filesystem, EnforcementStatus::Unavailable);
    assert_eq!(enforcement.cpu, EnforcementStatus::Unavailable);
}

#[test]
fn invalidating_a_plugin_generation_sets_failed_state() {
    // Arrange
    let mut lifecycle = ProcessLifecycle::Authenticated;

    // Act
    lifecycle.fail();

    // Assert
    assert_eq!(lifecycle, ProcessLifecycle::Failed);
}

async fn configure_providers(supervisor: &PluginProcessSupervisor) {
    supervisor
        .set_secret_provider(Arc::new(TestSecretProvider))
        .await;
    supervisor
        .set_capability_provider(Arc::new(TestCapabilityProvider))
        .await;
}

fn request(
    invocation_id: &str,
    secret_handles: &[&str],
    capabilities: &[&str],
) -> ExecuteNodeRequest {
    ExecuteNodeRequest {
        execution_id: "execution".into(),
        invocation_id: invocation_id.into(),
        invocation_token: String::new(),
        node_id: "node".into(),
        extension_id: "test.plugin".into(),
        extension_version: "1.0.0".into(),
        attempt: 1,
        deadline_ms: 1_000,
        idempotency_key: format!("execution/{invocation_id}"),
        hermetic: false,
        egress_policy_json: Vec::new(),
        resolved_input: b"{}".to_vec(),
        extension_state: Vec::new(),
        resume_signal: Default::default(),
        capabilities: capabilities.iter().map(|value| (*value).into()).collect(),
        redacted_context: Vec::new(),
        secret_handles: secret_handles.iter().map(|value| (*value).into()).collect(),
        operator_kind: "TEST.PLUGIN:RUN".into(),
        schema_version: 1,
        traceparent: String::new(),
        tracestate: String::new(),
        baggage: String::new(),
    }
}

fn secret_request(
    auth_token: &str,
    invocation_id: &str,
    invocation_token: &str,
    handle: &str,
) -> PluginHostResolveSecretRequest {
    PluginHostResolveSecretRequest {
        auth_token: auth_token.into(),
        plugin_id: "test.plugin".into(),
        invocation_id: invocation_id.into(),
        handle: handle.into(),
        invocation_token: invocation_token.into(),
    }
}

fn capability_request(
    auth_token: &str,
    invocation_id: &str,
    invocation_token: &str,
    capability: &str,
) -> CapabilityInvocation {
    CapabilityInvocation {
        auth_token: auth_token.into(),
        plugin_id: "test.plugin".into(),
        invocation_id: invocation_id.into(),
        invocation_token: invocation_token.into(),
        capability: capability.into(),
        operation: "invoke".into(),
        deadline_ms: 1_000,
        idempotency_key: "capability-idempotency".into(),
        content_type: "application/json".into(),
        payload: b"{}".to_vec(),
        hermetic: false,
        egress_policy_json: Vec::new(),
        traceparent: String::new(),
        tracestate: String::new(),
        baggage: String::new(),
        request_schema_digest: CAPABILITY_REQUEST_SCHEMA_DIGEST.into(),
        response_schema_digest: CAPABILITY_RESPONSE_SCHEMA_DIGEST.into(),
    }
}

fn permission_denied<T>(result: Result<T, tonic::Status>) -> bool {
    matches!(result, Err(status) if status.code() == tonic::Code::PermissionDenied)
}

async fn terminate_process(supervisor: &PluginProcessSupervisor) {
    {
        let mut processes = supervisor.processes.lock().await;
        processes
            .get_mut("test.plugin")
            .expect("test process")
            .child
            .start_kill()
            .expect("kill test process");
    }
    TimeTimeout(Duration::from_secs(1), async {
        loop {
            if supervisor.status("test.plugin").await.state == PluginLifecycleStatus::Unavailable {
                break;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("test process exited");
}

#[tokio::test]
async fn aborting_execute_revokes_secret_and_capability_authorization() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    configure_providers(&supervisor).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let invocation = request("abort", &["TOKEN"], &["test.capability"]);
    let task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute("test.plugin", &transport, invocation)
                .await
        }
    });
    transport.started.notified().await;
    let sent = transport.last_request();
    let auth_token = supervisor
        .launch_token("test.plugin")
        .await
        .expect("launch token");

    // Act
    let secret = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            &sent.invocation_id,
            &sent.invocation_token,
            "TOKEN",
        ))
        .await;
    let capability = supervisor
        .invoke_host_capability(capability_request(
            &auth_token,
            &sent.invocation_id,
            &sent.invocation_token,
            "test.capability",
        ))
        .await;
    task.abort();
    let join = task.await;
    let denied_secret = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            &sent.invocation_id,
            &sent.invocation_token,
            "TOKEN",
        ))
        .await;
    let denied_capability = supervisor
        .invoke_host_capability(capability_request(
            &auth_token,
            &sent.invocation_id,
            &sent.invocation_token,
            "test.capability",
        ))
        .await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(secret.is_ok());
    assert!(capability.is_ok());
    assert!(join.is_err());
    assert!(permission_denied(denied_secret));
    assert!(permission_denied(denied_capability));
}

#[tokio::test]
async fn hermetic_invocations_reject_network_capability_callbacks() {
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    configure_providers(&supervisor).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let mut invocation = request("hermetic", &[], &["flektor.http.request.v1"]);
    invocation.hermetic = true;
    let task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute("test.plugin", &transport, invocation)
                .await
        }
    });
    transport.started.notified().await;
    let sent = transport.last_request();
    let auth_token = supervisor
        .launch_token("test.plugin")
        .await
        .expect("launch token");
    let mut capability = capability_request(
        &auth_token,
        &sent.invocation_id,
        &sent.invocation_token,
        "flektor.http.request.v1",
    );
    capability.hermetic = true;

    let result = supervisor.invoke_host_capability(capability).await;
    transport.release.notify_one();
    assert!(task.await.expect("execute task").is_ok());
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    assert!(permission_denied(result));
}

#[tokio::test]
async fn timeout_of_streaming_execute_revokes_authorization() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_millis(20)).await;
    configure_providers(&supervisor).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let invocation = request("timeout", &["TOKEN"], &[]);
    let task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute_stream("test.plugin", &transport, invocation)
                .await
        }
    });
    transport.started.notified().await;
    let sent = transport.last_request();
    let auth_token = supervisor
        .launch_token("test.plugin")
        .await
        .expect("launch token");

    // Act
    let result = task.await.expect("timeout task");
    let denied = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            &sent.invocation_id,
            &sent.invocation_token,
            "TOKEN",
        ))
        .await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(matches!(result, Err(SupervisorError::Timeout)));
    assert!(permission_denied(denied));
}

#[tokio::test]
async fn normal_and_failed_execute_paths_revoke_authorization() {
    // Arrange
    let modes = [
        TransportMode::Success,
        TransportMode::Error,
        TransportMode::InvalidResponse,
    ];

    // Act
    for mode in modes {
        let supervisor = running_supervisor(Duration::from_secs(1)).await;
        configure_providers(&supervisor).await;
        let transport = TestTransport::new(mode);
        let result = supervisor
            .execute(
                "test.plugin",
                &transport,
                request("completed", &["TOKEN"], &[]),
            )
            .await;
        let sent = transport.last_request();
        let auth_token = supervisor
            .launch_token("test.plugin")
            .await
            .expect("launch token");
        let denied = supervisor
            .resolve_host_secret(secret_request(
                &auth_token,
                &sent.invocation_id,
                &sent.invocation_token,
                "TOKEN",
            ))
            .await;
        supervisor.stop(Duration::from_secs(1)).await.unwrap();

        // Assert
        match mode {
            TransportMode::Success => assert!(result.is_ok()),
            TransportMode::Error => {
                assert!(matches!(result, Err(SupervisorError::Transport(_))))
            }
            TransportMode::InvalidResponse => {
                assert!(matches!(
                    result,
                    Err(SupervisorError::Protocol(ProtocolError::EmptyResponse))
                ))
            }
            TransportMode::Blocking | TransportMode::InvalidStream => unreachable!(),
        }
        assert!(permission_denied(denied));
    }
}

#[tokio::test]
async fn invalid_stream_response_revokes_authorization() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    configure_providers(&supervisor).await;
    let transport = TestTransport::new(TransportMode::InvalidStream);

    // Act
    let result = supervisor
        .execute_stream(
            "test.plugin",
            &transport,
            request("invalid-stream", &["TOKEN"], &[]),
        )
        .await;
    let sent = transport.last_request();
    let auth_token = supervisor
        .launch_token("test.plugin")
        .await
        .expect("launch token");
    let denied = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            &sent.invocation_id,
            &sent.invocation_token,
            "TOKEN",
        ))
        .await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(matches!(
        result,
        Err(SupervisorError::Protocol(ProtocolError::EmptyResponse))
    ));
    assert!(permission_denied(denied));
}

#[tokio::test]
async fn duplicate_invocations_do_not_replace_existing_permissions() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    configure_providers(&supervisor).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let first_invocation = request("duplicate", &["TOKEN"], &[]);
    let first_task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute("test.plugin", &transport, first_invocation)
                .await
        }
    });
    transport.started.notified().await;
    let first_sent = transport.last_request();
    let auth_token = supervisor
        .launch_token("test.plugin")
        .await
        .expect("launch token");

    // Act
    let duplicate = supervisor
        .execute(
            "test.plugin",
            &transport,
            request("duplicate", &["NEW_TOKEN"], &[]),
        )
        .await;
    let first_permission = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            &first_sent.invocation_id,
            &first_sent.invocation_token,
            "TOKEN",
        ))
        .await;
    let replaced_permission = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            &first_sent.invocation_id,
            &first_sent.invocation_token,
            "NEW_TOKEN",
        ))
        .await;
    transport.release.notify_one();
    let first_result = first_task.await.expect("first task");
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(matches!(
        duplicate,
        Err(SupervisorError::InvalidConfig(message)) if message.contains("already active")
    ));
    assert_eq!(transport.request_count(), 1);
    assert!(first_permission.is_ok());
    assert!(permission_denied(replaced_permission));
    assert!(first_result.is_ok());
}

#[tokio::test]
async fn old_callback_tokens_are_rejected_after_identifier_reuse() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    configure_providers(&supervisor).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let first_task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute(
                    "test.plugin",
                    &transport,
                    request("reused", &["TOKEN"], &["test.capability"]),
                )
                .await
        }
    });
    transport.started.notified().await;
    let first_sent = transport.last_request();
    let auth_token = supervisor
        .launch_token("test.plugin")
        .await
        .expect("launch token");
    supervisor.revoke_plugin_invocations("test.plugin");
    let second_task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute(
                    "test.plugin",
                    &transport,
                    request("reused", &["NEW_TOKEN"], &["test.capability"]),
                )
                .await
        }
    });
    transport.started.notified().await;
    let second_sent = transport.last_request();

    // Act
    let old_callback = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            "reused",
            &first_sent.invocation_token,
            "NEW_TOKEN",
        ))
        .await;
    let missing_token = supervisor
        .resolve_host_secret(secret_request(&auth_token, "reused", "", "NEW_TOKEN"))
        .await;
    let old_capability = supervisor
        .invoke_host_capability(capability_request(
            &auth_token,
            "reused",
            &first_sent.invocation_token,
            "test.capability",
        ))
        .await;
    let current_callback = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            "reused",
            &second_sent.invocation_token,
            "NEW_TOKEN",
        ))
        .await;
    let current_old_permission = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            "reused",
            &second_sent.invocation_token,
            "TOKEN",
        ))
        .await;
    let current_capability = supervisor
        .invoke_host_capability(capability_request(
            &auth_token,
            "reused",
            &second_sent.invocation_token,
            "test.capability",
        ))
        .await;
    transport.release.notify_one();
    let first_result = first_task.await.expect("first task");
    let still_current = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            "reused",
            &second_sent.invocation_token,
            "NEW_TOKEN",
        ))
        .await;
    let still_current_capability = supervisor
        .invoke_host_capability(capability_request(
            &auth_token,
            "reused",
            &second_sent.invocation_token,
            "test.capability",
        ))
        .await;
    transport.release.notify_one();
    let second_result = second_task.await.expect("second task");
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert_ne!(first_sent.invocation_token, second_sent.invocation_token);
    assert!(permission_denied(old_callback));
    assert!(permission_denied(missing_token));
    assert!(permission_denied(old_capability));
    assert!(permission_denied(current_old_permission));
    assert!(current_callback.is_ok());
    assert!(current_capability.is_ok());
    assert!(still_current.is_ok());
    assert!(still_current_capability.is_ok());
    assert!(first_result.is_ok());
    assert!(second_result.is_ok());
}

#[tokio::test]
async fn stopping_a_plugin_revokes_all_active_invocations() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute("test.plugin", &transport, request("stop", &["TOKEN"], &[]))
                .await
        }
    });
    transport.started.notified().await;

    // Act
    supervisor.stop(Duration::from_secs(1)).await.unwrap();
    task.abort();
    let join = task.await;
    let active = supervisor
        .active_invocations
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .is_empty();

    // Assert
    assert!(join.is_err());
    assert!(active);
}

#[tokio::test]
async fn process_exit_observation_revokes_active_invocations() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    configure_providers(&supervisor).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute("test.plugin", &transport, request("exit", &["TOKEN"], &[]))
                .await
        }
    });
    transport.started.notified().await;
    let sent = transport.last_request();
    let auth_token = supervisor
        .launch_token("test.plugin")
        .await
        .expect("launch token");

    // Act
    terminate_process(&supervisor).await;
    let status = supervisor.status("test.plugin").await;
    let denied = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            &sent.invocation_id,
            &sent.invocation_token,
            "TOKEN",
        ))
        .await;
    task.abort();
    let join = task.await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert_eq!(status.state, PluginLifecycleStatus::Unavailable);
    assert!(permission_denied(denied));
    assert!(join.is_err());
}

#[tokio::test]
async fn restart_and_replacement_revoke_old_generation_tokens() {
    // Arrange
    for replacement in [false, true] {
        let supervisor = running_supervisor(Duration::from_secs(1)).await;
        configure_providers(&supervisor).await;
        let transport = TestTransport::new(TransportMode::Blocking);
        let task = tokio::spawn({
            let supervisor = supervisor.clone();
            let transport = transport.clone();
            async move {
                supervisor
                    .execute(
                        "test.plugin",
                        &transport,
                        request("generation", &["TOKEN"], &[]),
                    )
                    .await
            }
        });
        transport.started.notified().await;
        let sent = transport.last_request();
        let old_auth_token = supervisor
            .launch_token("test.plugin")
            .await
            .expect("launch token");

        // Act
        if replacement {
            supervisor.start().await.unwrap();
        } else {
            terminate_process(&supervisor).await;
            supervisor.restart_unhealthy("test.plugin").await.unwrap();
        }
        let new_auth_token = supervisor
            .launch_token("test.plugin")
            .await
            .expect("replacement launch token");
        let denied = supervisor
            .resolve_host_secret(secret_request(
                &new_auth_token,
                &sent.invocation_id,
                &sent.invocation_token,
                "TOKEN",
            ))
            .await;
        let active = supervisor
            .active_invocations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty();
        task.abort();
        let join = task.await;
        supervisor.stop(Duration::from_secs(1)).await.unwrap();

        // Assert
        assert_ne!(old_auth_token, new_auth_token);
        assert!(permission_denied(denied));
        assert!(active);
        assert!(join.is_err());
    }
}

#[test]
fn configuration_rejects_protocol_downgrade() {
    // Arrange
    let json = r#"{"plugins":[{"id":"acme.batch","executable":"/bin/true","protocol":"old"}]}"#;

    // Act
    let result = SupervisorConfig::from_json(json);

    // Assert
    assert!(matches!(
        result,
        Err(SupervisorError::ProtocolMismatch { .. })
    ));
}

#[test]
fn configuration_accepts_an_explicit_allowlist_entry() {
    // Arrange
    let json = r#"{"plugins":[{"id":"acme.batch","executable":"/bin/true"}]}"#;

    // Act
    let config = SupervisorConfig::from_json(json).expect("valid config");
    let supervisor = PluginProcessSupervisor::new(config, [PathBuf::from("/bin/true")])
        .expect("valid supervisor");

    // Assert
    assert_eq!(supervisor.config().plugins.len(), 1);
}

#[test]
fn configuration_rejects_in_process_placement() {
    // Arrange
    let json = r#"{"plugins":[{"id":"acme.batch","executable":"/bin/true","executionMode":"in-process"}]}"#;

    // Act
    let result = SupervisorConfig::from_json(json);

    // Assert
    assert!(
        matches!(result, Err(SupervisorError::InvalidConfig(message)) if message.contains("execution"))
    );
}

#[test]
fn configuration_rejects_secret_environment_values() {
    // Arrange
    let json = r#"{"plugins":[{"id":"acme.batch","executable":"/bin/true","environment":{"API_TOKEN":"do-not-pass"}}]}"#;

    // Act
    let result = SupervisorConfig::from_json(json);

    // Assert
    assert!(
        matches!(result, Err(SupervisorError::InvalidConfig(message)) if message.contains("secret"))
    );
}

#[test]
fn lifecycle_accepts_only_the_ordered_readiness_path() {
    // Arrange
    let mut lifecycle = ProcessLifecycle::Starting;
    let ordered_transitions = [
        (ProcessLifecycle::Starting, ProcessLifecycle::Authenticated),
        (ProcessLifecycle::Authenticated, ProcessLifecycle::Described),
        (
            ProcessLifecycle::Described,
            ProcessLifecycle::CapabilitiesVerified,
        ),
        (
            ProcessLifecycle::CapabilitiesVerified,
            ProcessLifecycle::EnforcementVerified,
        ),
        (
            ProcessLifecycle::EnforcementVerified,
            ProcessLifecycle::Ready,
        ),
    ];

    // Act
    for (expected, next) in ordered_transitions {
        transition(&mut lifecycle, expected, next, "test").expect("ordered transition");
    }
    let out_of_order = transition(
        &mut lifecycle,
        ProcessLifecycle::CapabilitiesVerified,
        ProcessLifecycle::Ready,
        "test",
    );

    // Assert
    assert_eq!(lifecycle, ProcessLifecycle::Ready);
    assert!(matches!(
        out_of_order,
        Err(SupervisorError::InvalidConfig(message)) if message.contains("cannot test sidecar")
    ));
}

#[tokio::test]
async fn enforcement_does_not_claim_unimplemented_resource_limits() {
    // Arrange
    let config = SupervisorConfig::from_json(
        r#"{"plugins":[{"id":"acme.batch","executable":"/bin/true"}]}"#,
    )
    .unwrap();
    let supervisor = PluginProcessSupervisor::new(config, [PathBuf::from("/bin/true")]).unwrap();

    // Act
    let enforcement = supervisor.enforcement("acme.batch").unwrap();

    // Assert
    assert_eq!(enforcement.environment, EnforcementStatus::Enforced);
    assert_eq!(enforcement.cpu, EnforcementStatus::Unavailable);
    assert_eq!(enforcement.memory, EnforcementStatus::Unavailable);
}

#[test]
fn unenforced_sidecars_require_explicit_development_mode() {
    // Arrange
    let config = SupervisorConfig::from_json(
        r#"{"plugins":[{"id":"acme.batch","executable":"/bin/true"}]}"#,
    )
    .unwrap();
    let production =
        PluginProcessSupervisor::new(config.clone(), [PathBuf::from("/bin/true")]).unwrap();
    let development = PluginProcessSupervisor::new_with_security_mode(
        config,
        [PathBuf::from("/bin/true")],
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    )
    .unwrap();

    // Act
    let production_allows = production.allows_unenforced_development();
    let development_allows = development.allows_unenforced_development();

    // Assert
    assert!(!production_allows);
    assert!(development_allows);
}

#[cfg(unix)]
#[tokio::test]
async fn development_mode_reaches_ready_without_claiming_enforcement() {
    // Arrange
    let supervisor = test_supervisor(Duration::from_secs(1));
    supervisor.start().await.expect("start test supervisor");
    {
        let mut processes = supervisor.processes.lock().await;
        processes
            .get_mut("test.plugin")
            .expect("test process")
            .lifecycle = ProcessLifecycle::CapabilitiesVerified;
    }

    // Act
    let ready = supervisor.mark_ready("test.plugin").await;
    let status = supervisor.status("test.plugin").await;
    let enforcement = supervisor.enforcement("test.plugin").unwrap();
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(ready.is_ok());
    assert_eq!(status.state, PluginLifecycleStatus::Running);
    assert_eq!(enforcement.cpu, EnforcementStatus::Unavailable);
    assert_eq!(enforcement.memory, EnforcementStatus::Unavailable);
}

#[tokio::test]
async fn spawned_sidecar_is_not_running_before_protocol_validation() {
    // Arrange
    let executable = test_executable();
    let config = SupervisorConfig::from_json(
        &serde_json::json!({
            "plugins": [{
                "id": "acme.batch",
                "executable": executable,
                "sha256": format!("sha256:{}", hex::encode(Sha256::digest(
                    FsRead(&executable).expect("read executable")
                ))),
            }]
        })
        .to_string(),
    )
    .unwrap();
    let supervisor = PluginProcessSupervisor::new_with_security_mode(
        config,
        [executable],
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    )
    .unwrap();

    // Act
    supervisor.start().await.unwrap();
    let status = supervisor.status("acme.batch").await;
    let mark_ready = supervisor.mark_ready("acme.batch").await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert_eq!(status.state, PluginLifecycleStatus::Starting);
    assert!(mark_ready.is_err());
}

#[tokio::test]
async fn execution_requires_ready_process_and_complete_enforcement() {
    // Arrange
    let supervisor = test_supervisor(Duration::from_secs(1));
    supervisor.start().await.expect("start test supervisor");
    let transport = TestTransport::new(TransportMode::Success);

    // Act
    let result = supervisor
        .execute("test.plugin", &transport, request("not-ready", &[], &[]))
        .await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(matches!(
        result,
        Err(SupervisorError::CapabilityUnavailable(message))
            if message == "sidecar is not ready"
    ));
    assert_eq!(transport.request_count(), 0);
}

#[tokio::test]
async fn live_restart_revokes_readiness_without_deadlocking() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute("test.plugin", &transport, request("live-restart", &[], &[]))
                .await
        }
    });
    transport.started.notified().await;

    // Act
    let restart = TimeTimeout(
        Duration::from_secs(1),
        supervisor.restart_unhealthy("test.plugin"),
    )
    .await
    .expect("restart completed");
    let status = supervisor.status("test.plugin").await;
    let rejected = supervisor
        .execute(
            "test.plugin",
            &TestTransport::new(TransportMode::Success),
            request("after-live-restart", &[], &[]),
        )
        .await;
    task.abort();
    let _ = task.await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert_eq!(restart.unwrap().state, PluginLifecycleStatus::Starting);
    assert_eq!(status.state, PluginLifecycleStatus::Starting);
    assert!(rejected.is_err());
}

#[tokio::test]
async fn failed_health_check_clears_readiness_and_revokes_invocations() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    configure_providers(&supervisor).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute(
                    "test.plugin",
                    &transport,
                    request("health", &["TOKEN"], &[]),
                )
                .await
        }
    });
    transport.started.notified().await;
    let sent = transport.last_request();
    let auth_token = supervisor
        .launch_token("test.plugin")
        .await
        .expect("launch token");

    // Act
    let health = supervisor
        .health(
            "test.plugin",
            &HealthTransport {
                mode: HealthMode::Unready,
            },
        )
        .await
        .expect("health response");
    let denied = supervisor
        .resolve_host_secret(secret_request(
            &auth_token,
            &sent.invocation_id,
            &sent.invocation_token,
            "TOKEN",
        ))
        .await;
    task.abort();
    let _ = task.await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(!health.ready);
    assert!(permission_denied(denied));
}

#[tokio::test]
async fn health_requires_transport_success_and_a_live_ready_generation() {
    // Arrange
    let success = running_supervisor(Duration::from_secs(1)).await;
    let ready_transport = HealthTransport {
        mode: HealthMode::Ready,
    };
    let error_transport = HealthTransport {
        mode: HealthMode::Error,
    };
    let timeout = test_supervisor(Duration::from_millis(1));
    timeout.start().await.expect("start timeout supervisor");
    timeout.mark_test_ready("test.plugin").await;
    let timeout_transport = HealthTransport {
        mode: HealthMode::Blocking,
    };

    // Act
    let ready = success.health("test.plugin", &ready_transport).await;
    let transport_error = success.health("test.plugin", &error_transport).await;
    let timed_out = timeout.health("test.plugin", &timeout_transport).await;
    let timeout_status = timeout.status("test.plugin").await;
    success.stop(Duration::from_secs(1)).await.unwrap();
    timeout.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(matches!(ready, Ok(response) if response.ready));
    assert!(matches!(
        transport_error,
        Err(SupervisorError::Transport(message)) if message == "health failed"
    ));
    assert!(matches!(timed_out, Err(SupervisorError::Timeout)));
    assert_eq!(timeout_status.state, PluginLifecycleStatus::Failed);
}

#[tokio::test]
async fn lifecycle_transport_covers_handshake_description_readiness_and_optional_calls() {
    // Arrange
    let supervisor = test_supervisor(Duration::from_secs(1));
    supervisor.start().await.expect("start test supervisor");
    let transport = LifecycleTransport::valid();
    let handshake_request = HandshakeRequest {
        protocol: PROTOCOL_NAME.into(),
        host_version: "host".into(),
        package_id: "test.package".into(),
        package_version: "1.2.3".into(),
        nonce: "nonce".into(),
        required_features: vec!["test.capability".into()],
    };

    // Act
    let handshake = supervisor
        .handshake("test.plugin", &transport, handshake_request)
        .await;
    let describe = supervisor
        .describe(
            "test.plugin",
            &transport,
            DescribeRequest {
                package_id: "test.package".into(),
                package_version: "1.2.3".into(),
            },
        )
        .await;
    let capabilities = supervisor.mark_capabilities_verified("test.plugin").await;
    let ready = supervisor.mark_ready("test.plugin").await;
    let health = supervisor.health("test.plugin", &transport).await;
    let stream = supervisor
        .execute_stream("test.plugin", &transport, request("stream", &[], &[]))
        .await;
    let execute = supervisor
        .execute("test.plugin", &transport, request("execute", &[], &[]))
        .await;
    let secret = supervisor
        .resolve_secret("test.plugin", &transport, "TOKEN")
        .await;
    let shutdown = supervisor
        .shutdown(
            "test.plugin",
            &transport,
            ShutdownRequest { deadline_ms: 100 },
        )
        .await;
    let missing_status = supervisor.status("missing.plugin").await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(matches!(handshake, Ok(response) if response.nonce == "nonce"));
    assert!(matches!(describe, Ok(response) if response.package_id == "test.package"));
    assert!(capabilities.is_ok());
    assert!(ready.is_ok());
    assert!(matches!(health, Ok(response) if response.ready));
    assert!(stream.is_ok());
    assert!(execute.is_ok());
    assert!(matches!(secret, Ok(response) if response.value == b"TOKEN"));
    assert!(matches!(shutdown, Ok(response) if response.accepted));
    assert_eq!(missing_status.state, PluginLifecycleStatus::Stopped);
}

#[tokio::test]
async fn cancelling_handshake_terminates_and_cleans_its_generation() {
    // Arrange
    let supervisor = test_supervisor(Duration::from_secs(10));
    supervisor.start().await.expect("start sidecar");
    let working_directory = supervisor
        .processes
        .lock()
        .await
        .get("test.plugin")
        .expect("started process")
        .working_directory
        .clone();
    let transport = Arc::new(BlockingHandshakeTransport {
        started: Notify::new(),
    });
    let handshake = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = Arc::clone(&transport);
        async move {
            supervisor
                .handshake(
                    "test.plugin",
                    transport.as_ref(),
                    HandshakeRequest {
                        protocol: PROTOCOL_NAME.into(),
                        host_version: "host".into(),
                        package_id: "test.plugin".into(),
                        package_version: "1.2.3".into(),
                        nonce: "nonce".into(),
                        required_features: Vec::new(),
                    },
                )
                .await
        }
    });
    transport.started.notified().await;

    // Act
    handshake.abort();
    let cancelled = handshake.await;
    let cleanup = TimeTimeout(Duration::from_secs(1), async {
        loop {
            let status = supervisor.status("test.plugin").await;
            let process_count = supervisor.processes.lock().await.len();
            if status.state == PluginLifecycleStatus::Failed
                && process_count == 0
                && !working_directory.exists()
            {
                break;
            }
            TaskYieldNow().await;
        }
    })
    .await;

    // Assert
    assert!(cancelled.is_err());
    assert!(cleanup.is_ok());
    supervisor.stop(Duration::from_secs(1)).await.unwrap();
}

#[test]
fn host_secret_resolution_requires_token_window_handle_and_permission() {
    // Arrange
    let valid = PluginHostResolveSecretRequest {
        auth_token: "token".into(),
        plugin_id: "acme.batch".into(),
        invocation_id: "invocation-1".into(),
        handle: "TOKEN".into(),
        invocation_token: "invocation-token".into(),
    };

    let mut wrong_token = valid.clone();
    wrong_token.auth_token = "wrong".into();
    let authorized_token = ConstantTimeToken::new("token");

    // Act
    let valid_result = authorize_secret_request(&valid, Some(&authorized_token), true, true);
    let expected =
        authorize_secret_request(&wrong_token, Some(&authorized_token), true, true).unwrap_err();
    let expected_code = expected.code();
    let expected_message = expected.message().to_string();

    let mut missing_handle = valid.clone();
    missing_handle.handle = "OTHER".into();
    let error = authorize_secret_request(&missing_handle, Some(&authorized_token), false, true)
        .unwrap_err();
    let error_code = error.code();
    let error_message = error.message().to_string();

    let after_window =
        authorize_secret_request(&valid, Some(&authorized_token), false, true).unwrap_err();
    let after_window_code = after_window.code();
    let after_window_message = after_window.message().to_string();

    let denied_permission =
        authorize_secret_request(&valid, Some(&authorized_token), true, false).unwrap_err();
    let denied_permission_code = denied_permission.code();
    let denied_permission_message = denied_permission.message().to_string();

    // Assert
    assert!(valid_result.is_ok());
    assert_eq!(expected_code, tonic::Code::PermissionDenied);
    assert_eq!(expected_message, "secret access denied");
    assert_eq!(error_code, expected_code);
    assert_eq!(error_message, expected_message);
    assert_eq!(after_window_code, expected_code);
    assert_eq!(after_window_message, expected_message);
    assert_eq!(denied_permission_code, expected_code);
    assert_eq!(denied_permission_message, expected_message);
}

#[tokio::test]
async fn supervisor_rejects_mismatched_launch_token() {
    // Arrange
    let supervisor = running_supervisor(Duration::from_secs(1)).await;
    configure_providers(&supervisor).await;
    let transport = TestTransport::new(TransportMode::Blocking);
    let task = tokio::spawn({
        let supervisor = supervisor.clone();
        let transport = transport.clone();
        async move {
            supervisor
                .execute(
                    "test.plugin",
                    &transport,
                    request("wrong-launch-token", &["TOKEN"], &["test.capability"]),
                )
                .await
        }
    });
    transport.started.notified().await;
    let invocation = transport.last_request();
    let launch_token = supervisor
        .launch_token("test.plugin")
        .await
        .expect("launch token");
    let wrong_token = "x".repeat(launch_token.len());

    // Act
    let secret = supervisor
        .resolve_host_secret(secret_request(
            &wrong_token,
            &invocation.invocation_id,
            &invocation.invocation_token,
            "TOKEN",
        ))
        .await;
    let capability = supervisor
        .invoke_host_capability(capability_request(
            &wrong_token,
            &invocation.invocation_id,
            &invocation.invocation_token,
            "test.capability",
        ))
        .await;
    task.abort();
    let _ = task.await;
    supervisor.stop(Duration::from_secs(1)).await.unwrap();

    // Assert
    assert!(permission_denied(secret));
    assert!(permission_denied(capability));
}

#[test]
fn preparation_verifies_before_staging_and_cleans_partial_output() {
    // Arrange
    let source_root = test_tempdir("source");
    let staging_root = test_tempdir("staging");
    let source = source_root.join("plugin");
    fs::write(&source, b"verified plugin").expect("plugin bytes");
    let allowlist = vec![source.clone()];
    let private_root = PrivateRoot::open(Some(&staging_root)).expect("verified staging root");
    let working_directory = staging_root.join("flektor-plugin-prepare.test-instance");

    // Act
    let result = prepare_plugin_files(
        "prepare.test",
        &source,
        Some(&format!("sha256:{}", "0".repeat(64))),
        &private_root,
        "test-instance",
        &allowlist,
        PluginSecurityMode::EnforceSha256,
    );

    // Assert
    assert!(matches!(
        result,
        Err(SupervisorError::ChecksumMismatch { .. })
    ));
    assert!(!working_directory.exists());
    fs::remove_dir_all(source_root).expect("source cleanup");
    fs::remove_dir_all(staging_root).expect("staging cleanup");
}

#[test]
fn preparation_stages_exactly_the_verified_bytes() {
    // Arrange
    let source_root = test_tempdir("source");
    let staging_root = test_tempdir("staging");
    let source = source_root.join("plugin");
    let bytes = b"verified plugin";
    fs::write(&source, bytes).expect("plugin bytes");
    let digest = hex::encode(Sha256::digest(bytes));
    let private_root = PrivateRoot::open(Some(&staging_root)).expect("verified staging root");

    // Act
    let prepared = prepare_plugin_files(
        "prepare.test",
        &source,
        Some(&format!("sha256:{digest}")),
        &private_root,
        "test-instance",
        SliceFromRef(&source),
        PluginSecurityMode::EnforceSha256,
    )
    .expect("verified preparation");
    let staged_bytes = fs::read(&prepared.executable).expect("staged bytes");

    // Assert
    assert_eq!(staged_bytes, bytes);
    assert_ne!(prepared.executable, source);
    assert!(prepared.working_directory.exists());
    #[cfg(unix)]
    assert_eq!(
        fs::metadata(&prepared.executable)
            .expect("staged executable metadata")
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    fs::remove_dir_all(prepared.working_directory).expect("cleanup staging");
    fs::remove_dir_all(source_root).expect("source cleanup");
    fs::remove_dir_all(staging_root).expect("staging cleanup");
}

#[cfg(windows)]
#[test]
fn a_sidecar_with_a_cleared_environment_keeps_the_windows_directory() {
    // Arrange
    let mut command = TokioCommand::new("sidecar");
    command.env_clear();

    // Act
    inherit_system_root(&mut command);
    let inherited = command
        .as_std()
        .get_envs()
        .map(|(name, value)| (name.to_owned(), value.is_some()))
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(inherited, [("SystemRoot".into(), true)]);
}
