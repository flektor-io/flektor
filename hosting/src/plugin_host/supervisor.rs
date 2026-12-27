#[cfg(feature = "plugin-manager")]
use std::env::consts::ARCH as EnvConstsARCH;
use std::io::Error as IoError;
use std::mem;
use tokio::runtime::Handle as RuntimeHandle;
use tokio::task::JoinHandle as TaskJoinHandle;
use tokio::task::spawn_blocking as TaskSpawnBlocking;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;

mod authorization;
mod files;
mod pid_registry;
mod private_root;
use authorization::{
    HostResolver, authorize_secret_request, capability_uses_egress, is_schema_digest,
};
use files::{
    PreparedPluginFiles, WorkingDirectoryLease, cleanup_working_directory, looks_sensitive,
    prepare_plugin_files, schedule_directory_cleanup, valid_environment_name, valid_plugin_id,
};
use pid_registry::PluginPidRegistry;
use private_root::PrivateRoot;

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
#[cfg(windows)]
use std::env::var_os as EnvVarOs;
#[cfg(target_os = "linux")]
use std::fs::canonicalize as FsCanonicalize;
#[cfg(unix)]
use std::fs::metadata as FsMetadata;
use std::net::SocketAddr;
#[cfg(target_os = "linux")]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(any(feature = "plugin-manager", target_os = "linux"))]
use std::path::Path;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use crate::plugin_host::grpc::{
    CapabilityInvocation, CapabilityResult, PluginHostResolveSecretRequest,
};
use crate::plugin_host::host::{HostCapabilityProvider, PluginHostSecretServer};
use crate::plugin_host::protocol::{
    DescribeRequest, DescribeResponse, ExecuteEvent, ExecuteNodeRequest, ExecuteNodeResponse,
    HandshakeRequest, HandshakeResponse, HealthCheckRequest, HealthCheckResponse,
    MAX_EXECUTE_BUFFER_BYTES, MAX_EXECUTE_EVENTS, MAX_PAYLOAD_BYTES, ProtocolError,
    ResolveSecretRequest, ResolveSecretResponse, ShutdownRequest, ShutdownResponse,
};
#[cfg(feature = "plugin-manager")]
use crate::plugin_manager::COMPONENT_RUNNER_PACKAGE_ID;
use async_trait::async_trait;
pub use flektor_plugin_sdk::plugin_protocol::PROTOCOL_NAME;
#[cfg(target_os = "linux")]
use flektor_plugin_sdk::sandbox_linux::{
    Generation as LinuxGeneration, ParentDeathGuard, PreparedEnforcement,
};
use flektor_plugin_sdk::{
    ComponentExecutionPolicy, ConstantTimeToken, ExecutionMode as ExtensionExecutionMode,
    capability_schema_digests,
};
#[cfg(feature = "plugin-manager")]
use flektor_plugin_sdk::{VerifiedPackageIdentity, VerifiedPluginInstall};
use serde::{Deserialize, Serialize};
#[cfg(feature = "plugin-manager")]
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PluginSecurityMode {
    #[default]
    EnforceSha256,
    AllowUnverifiedInDevelopment,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum SidecarTrust {
    #[default]
    Untrusted,
    VerifiedConsented,
}

impl SidecarTrust {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "Serde skip_serializing_if callbacks require a reference"
    )]
    fn is_untrusted(&self) -> bool {
        *self == Self::Untrusted
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PlatformTier {
    Full,
    TrustedOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnforcementPlatform {
    tier: PlatformTier,
}

impl EnforcementPlatform {
    pub const fn current() -> Self {
        #[cfg(target_os = "linux")]
        {
            Self {
                tier: PlatformTier::Full,
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            Self {
                tier: PlatformTier::TrustedOnly,
            }
        }
    }

    pub const fn tier(self) -> PlatformTier {
        self.tier
    }

    pub const fn supports_full_enforcement(self) -> bool {
        matches!(self.tier, PlatformTier::Full)
    }

    #[cfg(test)]
    pub const fn for_tests(tier: PlatformTier) -> Self {
        Self { tier }
    }
}

pub struct SidecarAdmission;

impl SidecarAdmission {
    pub fn check(
        plugin: &PluginConfig,
        security_mode: PluginSecurityMode,
        tier: PlatformTier,
    ) -> Result<(), SupervisorError> {
        match plugin.execution_policy {
            Some(ComponentExecutionPolicy::TrustedNative) => {
                if plugin.trust != SidecarTrust::VerifiedConsented || plugin.sha256.is_none() {
                    return Err(SupervisorError::UntrustedSidecarUnsupported {
                        plugin_id: plugin.id.clone(),
                        platform: tier,
                    });
                }
                #[cfg(feature = "plugin-manager")]
                if !plugin
                    .verified_runner_identity()
                    .or_else(|| plugin.verified_identity())
                    .is_some_and(|identity| plugin.target_matches_host(identity.target_triple()))
                {
                    return Err(SupervisorError::CapabilityUnavailable(
                        "verified executable target does not match this Host".into(),
                    ));
                }
            }
            Some(ComponentExecutionPolicy::Isolated) => {
                if tier != PlatformTier::Full {
                    return Err(SupervisorError::CapabilityUnavailable(
                        "isolated native execution is unavailable on this platform tier".into(),
                    ));
                }
                #[cfg(feature = "plugin-manager")]
                if plugin
                    .verified_runner_identity()
                    .or_else(|| plugin.verified_identity())
                    .is_some_and(|identity| !plugin.target_matches_host(identity.target_triple()))
                {
                    return Err(SupervisorError::CapabilityUnavailable(
                        "verified component runtime target does not match this Host".into(),
                    ));
                }
            }
            Some(_) => {
                return Err(SupervisorError::CapabilityUnavailable(
                    "this Host does not know the component execution policy".into(),
                ));
            }
            None if security_mode == PluginSecurityMode::AllowUnverifiedInDevelopment => {}
            None if tier != PlatformTier::Full => {
                return Err(SupervisorError::UntrustedSidecarUnsupported {
                    plugin_id: plugin.id.clone(),
                    platform: tier,
                });
            }
            None => {}
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginLimits {
    #[serde(default = "default_startup_timeout")]
    pub startup_timeout: DurationMs,
    #[serde(default = "default_request_timeout")]
    pub request_timeout: DurationMs,
    #[serde(default = "default_payload")]
    pub max_payload_bytes: usize,
    #[serde(default = "default_memory")]
    pub max_memory_mb: u64,
    #[serde(default = "default_cpu")]
    pub max_cpu_percent: u32,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct DurationMs(pub u64);

impl DurationMs {
    pub fn duration(self) -> Duration {
        Duration::from_millis(self.0)
    }
}

impl Default for PluginLimits {
    fn default() -> Self {
        Self {
            startup_timeout: default_startup_timeout(),
            request_timeout: default_request_timeout(),
            max_payload_bytes: default_payload(),
            max_memory_mb: default_memory(),
            max_cpu_percent: default_cpu(),
        }
    }
}

fn default_startup_timeout() -> DurationMs {
    DurationMs(10_000)
}
fn default_request_timeout() -> DurationMs {
    DurationMs(60_000)
}
fn default_payload() -> usize {
    MAX_PAYLOAD_BYTES
}
fn default_memory() -> u64 {
    512
}
fn default_cpu() -> u32 {
    100
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestartPolicy {
    #[serde(default = "default_restarts")]
    pub max_restarts: u32,
    #[serde(default = "default_backoff")]
    pub backoff: DurationMs,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        Self {
            max_restarts: default_restarts(),
            backoff: default_backoff(),
        }
    }
}

fn default_restarts() -> u32 {
    5
}
fn default_backoff() -> DurationMs {
    DurationMs(1_000)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginConfig {
    pub id: String,
    pub executable: PathBuf,
    #[serde(default = "default_protocol")]
    pub protocol: String,
    #[serde(default)]
    pub sha256: Option<String>,
    #[serde(default)]
    pub limits: PluginLimits,
    #[serde(default)]
    pub restart: RestartPolicy,
    #[serde(default)]
    pub capabilities: Vec<String>,

    #[serde(default)]
    pub environment: BTreeMap<String, String>,

    #[serde(default)]
    pub working_directory: Option<PathBuf>,

    #[serde(default)]
    pub endpoint: Option<String>,

    #[serde(default)]
    pub secret_permissions: BTreeSet<String>,
    #[serde(default = "default_grpc_mode")]
    pub execution_mode: ExtensionExecutionMode,
    /// Explicit posture; omitted production configuration is isolated and development stays distinct.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_policy: Option<ComponentExecutionPolicy>,
    #[serde(skip_deserializing, default, skip_serializing_if = "Option::is_none")]
    expected_descriptors_sha256: Option<String>,
    #[cfg(feature = "plugin-manager")]
    #[serde(skip)]
    verified_identity: Option<VerifiedPackageIdentity>,
    #[cfg(feature = "plugin-manager")]
    #[serde(skip)]
    verified_runner_identity: Option<VerifiedPackageIdentity>,
    #[serde(
        skip_deserializing,
        default,
        skip_serializing_if = "SidecarTrust::is_untrusted"
    )]
    trust: SidecarTrust,
}

impl PluginConfig {
    /// Creates an untrusted sidecar configuration with the workspace defaults.
    pub fn new(id: impl Into<String>, executable: PathBuf) -> Self {
        Self {
            id: id.into(),
            executable,
            protocol: default_protocol(),
            sha256: None,
            limits: PluginLimits::default(),
            restart: RestartPolicy::default(),
            capabilities: Vec::new(),
            environment: BTreeMap::new(),
            working_directory: None,
            endpoint: None,
            secret_permissions: BTreeSet::new(),
            execution_mode: ExtensionExecutionMode::Grpc,
            execution_policy: None,
            expected_descriptors_sha256: None,
            #[cfg(feature = "plugin-manager")]
            verified_identity: None,
            #[cfg(feature = "plugin-manager")]
            verified_runner_identity: None,
            trust: SidecarTrust::Untrusted,
        }
    }

    /// Associates a manager-produced install proof with its exact executable and digest.
    #[cfg(feature = "plugin-manager")]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn with_verified_install(
        mut self,
        install: VerifiedPluginInstall,
    ) -> Result<Self, SupervisorError> {
        if !install.binds_executable(&self.executable) {
            return Err(SupervisorError::InvalidConfig(
                "verified install does not match the configured executable".into(),
            ));
        }
        let descriptors_sha256 = install.descriptors_sha256().ok_or_else(|| {
            SupervisorError::InvalidConfig(
                "verified install has no signed operator descriptor digest".into(),
            )
        })?;
        let verified_identity = install.package_identity().cloned().ok_or_else(|| {
            SupervisorError::InvalidConfig("verified install has no signed package identity".into())
        })?;
        if verified_identity.package_id() != self.id {
            return Err(SupervisorError::InvalidConfig(
                "verified package identity does not match the configured plugin id".into(),
            ));
        }
        self.environment.insert(
            "FLEKTOR_PLUGIN_VERSION".into(),
            verified_identity.version().to_owned(),
        );
        self.sha256 = Some(install.executable_sha256().to_owned());
        self.expected_descriptors_sha256 = Some(descriptors_sha256.to_owned());
        self.verified_identity = Some(verified_identity);
        self.verified_runner_identity = None;
        self.trust = SidecarTrust::VerifiedConsented;
        Ok(self)
    }

    #[cfg(feature = "plugin-manager")]
    /// Binds a verified native runner to a verified Wasm component and its expected metadata.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn with_verified_wasm_runner(
        mut self,
        runner_install: VerifiedPluginInstall,
        component_install: VerifiedPluginInstall,
        component_path: &Path,
        runner_metadata_json: String,
    ) -> Result<Self, SupervisorError> {
        let runner_metadata: Value = serde_json::from_str(&runner_metadata_json).map_err(|_| {
            SupervisorError::InvalidConfig("verified Wasm runner metadata is invalid".into())
        })?;
        if !runner_install.binds_executable(&self.executable)
            || !component_install.binds_executable(component_path)
            || runner_metadata_json.len() > 1024 * 1024
        {
            return Err(SupervisorError::InvalidConfig(
                "verified runner or component install does not match the configured path".into(),
            ));
        }
        let runner_identity = runner_install.package_identity().cloned().ok_or_else(|| {
            SupervisorError::InvalidConfig(
                "verified component runner has no package identity".into(),
            )
        })?;
        let component_identity =
            component_install
                .package_identity()
                .cloned()
                .ok_or_else(|| {
                    SupervisorError::InvalidConfig(
                        "verified Wasm component has no package identity".into(),
                    )
                })?;
        let descriptors_sha256 = component_install.descriptors_sha256().ok_or_else(|| {
            SupervisorError::InvalidConfig(
                "verified Wasm component has no signed operator descriptor digest".into(),
            )
        })?;
        if runner_identity.package_id() != COMPONENT_RUNNER_PACKAGE_ID
            || component_identity.package_id() != self.id
            || self.execution_mode != ExtensionExecutionMode::Grpc
            || runner_metadata.get("packageId").and_then(Value::as_str)
                != Some(component_identity.package_id())
            || runner_metadata
                .get("packageVersion")
                .and_then(Value::as_str)
                != Some(component_identity.version())
            || runner_metadata
                .get("componentPath")
                .and_then(Value::as_str)
                .is_none_or(|path| Path::new(path) != component_path)
            || runner_metadata
                .get("componentSha256")
                .and_then(Value::as_str)
                != Some(component_install.executable_sha256())
            || runner_metadata
                .get("descriptorSha256")
                .and_then(Value::as_str)
                != Some(descriptors_sha256)
        {
            return Err(SupervisorError::InvalidConfig(
                "verified component and runner identities do not match activation".into(),
            ));
        }
        self.sha256 = Some(runner_install.executable_sha256().to_owned());
        self.expected_descriptors_sha256 = Some(descriptors_sha256.to_owned());
        self.verified_identity = Some(component_identity);
        self.verified_runner_identity = Some(runner_identity);
        self.environment.insert(
            "FLEKTOR_PLUGIN_VERSION".into(),
            component_install
                .package_identity()
                .ok_or_else(|| {
                    SupervisorError::InvalidConfig(
                        "verified Wasm component has no signed package identity".into(),
                    )
                })?
                .version()
                .to_owned(),
        );
        self.environment
            .insert("FLEKTOR_WASM_RUNNER_METADATA".into(), runner_metadata_json);
        self.execution_policy = Some(ComponentExecutionPolicy::TrustedNative);
        self.trust = SidecarTrust::VerifiedConsented;
        Ok(self)
    }

    pub const fn trust(&self) -> SidecarTrust {
        self.trust
    }

    #[cfg(feature = "plugin-manager")]
    fn verified_identity(&self) -> Option<&VerifiedPackageIdentity> {
        self.verified_identity.as_ref()
    }

    #[cfg(feature = "plugin-manager")]
    fn verified_runner_identity(&self) -> Option<&VerifiedPackageIdentity> {
        self.verified_runner_identity.as_ref()
    }

    pub fn with_execution_policy(mut self, policy: ComponentExecutionPolicy) -> Self {
        self.execution_policy = Some(policy);
        self
    }

    fn requires_isolation(&self, security_mode: PluginSecurityMode) -> bool {
        match self.execution_policy {
            Some(ComponentExecutionPolicy::Isolated) => true,
            Some(ComponentExecutionPolicy::TrustedNative) => false,
            // A policy that this Host does not know gets the strictest handling.
            Some(_) => true,
            None => security_mode != PluginSecurityMode::AllowUnverifiedInDevelopment,
        }
    }

    fn package_identity_key(&self) -> String {
        #[cfg(feature = "plugin-manager")]
        if let Some(identity) = self.verified_identity() {
            return format!(
                "{}@{}#{}#{}",
                identity.package_id(),
                identity.version(),
                identity.target_triple(),
                identity.artifact_sha256()
            );
        }
        self.id.clone()
    }

    #[cfg(feature = "plugin-manager")]
    fn target_matches_host(&self, target_triple: &str) -> bool {
        let target_architecture = target_triple.split('-').next().unwrap_or_default();
        if target_architecture != EnvConstsARCH {
            return false;
        }
        #[cfg(target_os = "linux")]
        {
            #[cfg(target_env = "gnu")]
            return target_triple.ends_with("-linux-gnu");
            #[cfg(target_env = "musl")]
            return target_triple.ends_with("-linux-musl");
            #[cfg(not(any(target_env = "gnu", target_env = "musl")))]
            return false;
        }
        #[cfg(target_os = "macos")]
        {
            target_triple.ends_with("-apple-darwin")
        }
        #[cfg(target_os = "windows")]
        {
            #[cfg(target_env = "msvc")]
            return target_triple.ends_with("-windows-msvc");
            #[cfg(target_env = "gnu")]
            return target_triple.ends_with("-windows-gnu");
            #[cfg(not(any(target_env = "msvc", target_env = "gnu")))]
            return false;
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        {
            false
        }
    }
}

fn default_grpc_mode() -> ExtensionExecutionMode {
    ExtensionExecutionMode::Grpc
}

fn default_protocol() -> String {
    PROTOCOL_NAME.into()
}

#[cfg(target_os = "linux")]
fn find_unshare_launcher() -> Result<PathBuf, SupervisorError> {
    ["/usr/bin/unshare", "/bin/unshare"]
        .into_iter()
        .find_map(|candidate| FsCanonicalize(candidate).ok())
        .ok_or_else(|| {
            SupervisorError::CapabilityUnavailable(
                "required user and network namespace launcher is unavailable".into(),
            )
        })
}

#[cfg(target_os = "linux")]
async fn probe_network_namespace(launcher: &Path) -> Result<(), SupervisorError> {
    let executable = ["/usr/bin/true", "/bin/true"]
        .into_iter()
        .find(|candidate| Path::new(candidate).is_file())
        .ok_or_else(|| {
            SupervisorError::CapabilityUnavailable(
                "required user and network namespace probe is unavailable".into(),
            )
        })?;
    let mut command = Command::new(launcher);
    command
        .args(["--user", "--map-root-user", "--net", "--", executable])
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let available = matches!(
        TimeTimeout(Duration::from_secs(5), command.status()).await,
        Ok(Ok(status)) if status.success()
    );
    if available {
        Ok(())
    } else {
        Err(SupervisorError::CapabilityUnavailable(
            "required user and network namespaces are unavailable or denied by policy".into(),
        ))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorConfig {
    pub plugins: Vec<PluginConfig>,
}

impl SupervisorConfig {
    pub fn from_json(value: &str) -> Result<Self, SupervisorError> {
        Self::from_json_with_security_mode(value, PluginSecurityMode::EnforceSha256)
    }

    pub fn from_json_with_security_mode(
        value: &str,
        security_mode: PluginSecurityMode,
    ) -> Result<Self, SupervisorError> {
        let raw: serde_json::Value = serde_json::from_str(value)
            .map_err(|error| SupervisorError::InvalidConfig(error.to_string()))?;
        let claims_verified_trust = raw
            .get("plugins")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|plugins| {
                plugins.iter().any(|plugin| {
                    plugin
                        .get("trust")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|trust| trust.eq_ignore_ascii_case("verifiedConsented"))
                })
            });
        if claims_verified_trust
            && security_mode != PluginSecurityMode::AllowUnverifiedInDevelopment
        {
            return Err(SupervisorError::ManualVerifiedTrust);
        }
        let config = serde_json::from_value(raw)
            .map_err(|error| SupervisorError::InvalidConfig(error.to_string()))?;
        Self::validate(&config)?;
        Ok(config)
    }

    pub fn validate(config: &Self) -> Result<(), SupervisorError> {
        let mut ids = BTreeSet::new();
        for plugin in &config.plugins {
            validate_plugin_identity(plugin, &mut ids)?;
            validate_plugin_limits(plugin)?;
            validate_plugin_environment(plugin)?;
            validate_plugin_working_directory(plugin)?;
            validate_plugin_endpoint(plugin)?;
        }
        Ok(())
    }
}

fn validate_plugin_identity(
    plugin: &PluginConfig,
    ids: &mut BTreeSet<String>,
) -> Result<(), SupervisorError> {
    if !valid_plugin_id(&plugin.id) || !ids.insert(plugin.package_identity_key()) {
        return Err(SupervisorError::InvalidConfig(
            "plugin ids must be non-empty and package instances must be unique".into(),
        ));
    }
    if plugin.protocol != PROTOCOL_NAME {
        return Err(SupervisorError::ProtocolMismatch {
            expected: PROTOCOL_NAME.into(),
            actual: plugin.protocol.clone(),
        });
    }
    if plugin.execution_mode != ExtensionExecutionMode::Grpc {
        return Err(SupervisorError::InvalidConfig(
            "gRPC plugin entries must explicitly select gRPC execution".into(),
        ));
    }
    if plugin.executable.as_os_str().is_empty() {
        return Err(SupervisorError::InvalidConfig(
            "plugin executable is required".into(),
        ));
    }
    Ok(())
}

fn validate_plugin_limits(plugin: &PluginConfig) -> Result<(), SupervisorError> {
    if plugin.limits.max_payload_bytes == 0
        || plugin.limits.max_payload_bytes > MAX_PAYLOAD_BYTES
        || plugin.limits.max_memory_mb == 0
        || plugin.limits.max_cpu_percent == 0
        || plugin.limits.max_cpu_percent > 1000
    {
        return Err(SupervisorError::InvalidConfig(
            "plugin limits are outside the host bounds".into(),
        ));
    }
    Ok(())
}

fn validate_plugin_environment(plugin: &PluginConfig) -> Result<(), SupervisorError> {
    for (name, value) in &plugin.environment {
        if !valid_environment_name(name) || value.contains('\0') {
            return Err(SupervisorError::InvalidConfig(
                "plugin environment contains an invalid variable name or value".into(),
            ));
        }
        if looks_sensitive(name) {
            return Err(SupervisorError::InvalidConfig(
                "secret material must be resolved by handle, never placed in sidecar environment"
                    .into(),
            ));
        }
    }
    Ok(())
}

fn validate_plugin_working_directory(plugin: &PluginConfig) -> Result<(), SupervisorError> {
    if let Some(directory) = &plugin.working_directory
        && directory.as_os_str().is_empty()
    {
        return Err(SupervisorError::InvalidConfig(
            "plugin working directory must not be empty".into(),
        ));
    }
    Ok(())
}

fn validate_plugin_endpoint(plugin: &PluginConfig) -> Result<(), SupervisorError> {
    if let Some(endpoint) = &plugin.endpoint {
        let address = endpoint.parse::<SocketAddr>().map_err(|_| {
            SupervisorError::InvalidConfig(
                "plugin endpoint must be a loopback socket address".into(),
            )
        })?;
        if !address.ip().is_loopback() {
            return Err(SupervisorError::InvalidConfig(
                "plugin endpoint must be a loopback socket address".into(),
            ));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginLifecycleStatus {
    Prepared,
    Starting,
    Healthy,
    Draining,
    Stopped,
    Failed,
}

impl PluginLifecycleStatus {
    #[allow(non_upper_case_globals)]
    pub const Running: Self = Self::Healthy;

    #[allow(non_upper_case_globals)]
    pub const Unavailable: Self = Self::Failed;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PluginStatus {
    pub state: PluginLifecycleStatus,
    pub tier: PlatformTier,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Verified package identity scoped to one in-process Host instance.
pub struct PluginInstanceIdentity {
    pub package_id: String,
    pub package_version: String,
    pub artifact_sha256: String,
    pub target_triple: String,
    pub host_instance_id: String,
    instance_id: String,
}

impl PluginInstanceIdentity {
    /// Returns the opaque address used to select this exact running package instance.
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }
}

impl PluginStatus {
    pub const fn new(state: PluginLifecycleStatus, tier: PlatformTier) -> Self {
        Self { state, tier }
    }

    #[allow(non_upper_case_globals)]
    pub const Stopped: Self = Self::new(PluginLifecycleStatus::Stopped, PlatformTier::Full);
    #[allow(non_upper_case_globals)]
    pub const Running: Self = Self::new(PluginLifecycleStatus::Running, PlatformTier::Full);
    #[allow(non_upper_case_globals)]
    pub const Unavailable: Self = Self::new(PluginLifecycleStatus::Unavailable, PlatformTier::Full);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnforcementStatus {
    Enforced,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PluginEnforcement {
    pub tier: PlatformTier,
    pub environment: EnforcementStatus,
    pub filesystem: EnforcementStatus,
    pub network: EnforcementStatus,
    pub cpu: EnforcementStatus,
    pub memory: EnforcementStatus,
}

impl PluginEnforcement {
    fn unavailable(tier: PlatformTier) -> Self {
        Self {
            tier,
            environment: EnforcementStatus::Enforced,
            filesystem: EnforcementStatus::Unavailable,
            network: EnforcementStatus::Unavailable,
            cpu: EnforcementStatus::Unavailable,
            memory: EnforcementStatus::Unavailable,
        }
    }

    #[cfg(any(target_os = "linux", test))]
    fn enforced(tier: PlatformTier) -> Self {
        Self {
            tier,
            environment: EnforcementStatus::Enforced,
            filesystem: EnforcementStatus::Enforced,
            network: EnforcementStatus::Enforced,
            cpu: EnforcementStatus::Enforced,
            memory: EnforcementStatus::Enforced,
        }
    }

    fn unavailable_resource(self) -> Option<&'static str> {
        [
            ("filesystem", self.filesystem),
            ("network", self.network),
            ("cpu", self.cpu),
            ("memory", self.memory),
        ]
        .into_iter()
        .find_map(|(name, status)| (status == EnforcementStatus::Unavailable).then_some(name))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisorErrorCode {
    UntrustedSidecarUnsupported,
}

impl SupervisorErrorCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UntrustedSidecarUnsupported => "PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED",
        }
    }
}

#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error("invalid plugin configuration: <redacted>")]
    InvalidConfig(String),
    #[error("manually configured sidecars cannot claim verified consent")]
    ManualVerifiedTrust,
    #[error("plugin <redacted> is untrusted and unsupported on the {platform:?} platform tier")]
    UntrustedSidecarUnsupported {
        plugin_id: String,
        platform: PlatformTier,
    },
    #[error("plugin executable is not allowlisted: <redacted>")]
    NotAllowlisted(PathBuf),
    #[error("plugin executable does not exist: <redacted>")]
    MissingExecutable(PathBuf),
    #[error("plugin checksum mismatch for {path}: expected {expected}, got {actual}")]
    ChecksumMismatch {
        path: PathBuf,
        expected: String,
        actual: String,
    },
    #[error("plugin protocol mismatch: expected {expected}, got {actual}")]
    ProtocolMismatch { expected: String, actual: String },
    #[error("plugin process failed: <redacted>")]
    Process(#[from] IoError),
    #[error("plugin RPC transport failed: <redacted>")]
    Transport(String),
    #[error("plugin {id} is not running")]
    NotRunning { id: String },
    #[error("plugin request timed out")]
    Timeout,
    #[error("plugin payload rejected: <redacted>")]
    Protocol(#[from] ProtocolError),
    #[error("plugin transport does not implement <redacted>")]
    UnsupportedOperation(&'static str),
    #[error("plugin capability `<redacted>` cannot be enforced by this supervisor")]
    CapabilityUnavailable(String),
}

impl SupervisorError {
    pub const fn code(&self) -> Option<SupervisorErrorCode> {
        match self {
            Self::UntrustedSidecarUnsupported { .. } => {
                Some(SupervisorErrorCode::UntrustedSidecarUnsupported)
            }
            _ => None,
        }
    }

    pub const fn classification(&self) -> Option<&'static str> {
        match self {
            Self::UntrustedSidecarUnsupported { .. } => Some("unavailable"),
            _ => None,
        }
    }

    pub const fn is_terminal(&self) -> bool {
        matches!(self, Self::UntrustedSidecarUnsupported { .. })
    }
}

#[async_trait]
pub trait HostSecretProvider: Send + Sync {
    async fn resolve(&self, handle: &str) -> Result<Vec<u8>, SupervisorError>;

    async fn resolve_for(
        &self,
        _plugin_id: &str,
        _invocation_id: &str,
        handle: &str,
    ) -> Result<Vec<u8>, SupervisorError> {
        self.resolve(handle).await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProcessLifecycle {
    Starting,
    Authenticated,
    Described,
    CapabilitiesVerified,
    EnforcementVerified,
    Ready,
    Failed,
    Stopping,
}

impl ProcessLifecycle {
    fn fail(&mut self) {
        *self = Self::Failed;
    }
}

struct ProcessEntry {
    child: Child,
    plugin_id: String,
    launch_token: ConstantTimeToken,
    working_directory: PathBuf,
    #[cfg(feature = "plugin-manager")]
    plugin_endpoint: Option<String>,
    owns_working_directory: bool,
    host_server: AbortOnDropTask,
    lifecycle: ProcessLifecycle,
    enforcement: PluginEnforcement,
    enforcement_required: bool,
    pid_registry: PluginPidRegistry,
    pid_record: PathBuf,
    #[cfg(target_os = "linux")]
    linux_generation: Option<LinuxGeneration>,
}

enum HostListener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(UnixListener, u32),
}

fn transition(
    lifecycle: &mut ProcessLifecycle,
    expected: ProcessLifecycle,
    next: ProcessLifecycle,
    operation: &str,
) -> Result<(), SupervisorError> {
    if *lifecycle != expected {
        return Err(SupervisorError::InvalidConfig(format!(
            "cannot {operation} sidecar from lifecycle state {:?}",
            lifecycle
        )));
    }
    *lifecycle = next;
    Ok(())
}

type InvocationKey = (String, String);
type InvocationToken = ConstantTimeToken;

#[derive(Clone, Debug)]
struct ActiveInvocation {
    invocation_token: InvocationToken,
    secret_handles: BTreeSet<String>,
    capabilities: BTreeSet<String>,
    hermetic: bool,
    egress_policy_json: Vec<u8>,
}

type ActiveInvocations = BTreeMap<InvocationKey, ActiveInvocation>;

struct InvocationLease {
    active_invocations: Arc<StdMutex<ActiveInvocations>>,
    key: InvocationKey,
    invocation_token: InvocationToken,
}

impl InvocationLease {
    fn invocation_token(&self) -> &str {
        self.invocation_token.expose()
    }
}

impl Drop for InvocationLease {
    fn drop(&mut self) {
        let mut active_invocations = self
            .active_invocations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Reused invocation identifiers can replace this entry; an old lease must not revoke the newer token.
        let owns_entry = active_invocations.get(&self.key).is_some_and(|invocation| {
            invocation
                .invocation_token
                .matches(self.invocation_token.expose())
        });
        if owns_entry {
            active_invocations.remove(&self.key);
        }
    }
}

impl Drop for ProcessEntry {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        self.host_server.abort();
        let _ = self.pid_registry.remove(&self.plugin_id, &self.pid_record);
        #[cfg(target_os = "linux")]
        if let Some(generation) = &self.linux_generation {
            generation.cleanup();
        }
        if self.owns_working_directory {
            schedule_directory_cleanup(self.working_directory.clone());
        }
    }
}

struct LifecycleFailureGuard {
    states: Arc<StdMutex<BTreeMap<String, PluginLifecycleStatus>>>,
    instance_key: String,
    armed: bool,
}

impl LifecycleFailureGuard {
    fn new(
        states: Arc<StdMutex<BTreeMap<String, PluginLifecycleStatus>>>,
        instance_key: String,
    ) -> Self {
        Self {
            states,
            instance_key,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for LifecycleFailureGuard {
    fn drop(&mut self) {
        if self.armed {
            self.states
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(self.instance_key.clone(), PluginLifecycleStatus::Failed);
        }
    }
}

struct StartupRollbackGuard {
    supervisor: PluginProcessSupervisor,
    armed: bool,
}

impl StartupRollbackGuard {
    fn new(supervisor: PluginProcessSupervisor) -> Self {
        Self {
            supervisor,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

struct GenerationFailureGuard {
    supervisor: PluginProcessSupervisor,
    instance_key: String,
    launch_token: String,
    armed: bool,
}

impl GenerationFailureGuard {
    fn new(
        supervisor: PluginProcessSupervisor,
        instance_key: String,
        launch_token: String,
    ) -> Self {
        Self {
            supervisor,
            instance_key,
            launch_token,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for GenerationFailureGuard {
    fn drop(&mut self) {
        if self.armed
            && let Ok(runtime) = RuntimeHandle::try_current()
        {
            let supervisor = self.supervisor.clone();
            let instance_key = self.instance_key.clone();
            let launch_token = self.launch_token.clone();
            runtime.spawn(async move {
                supervisor
                    .invalidate_generation(&instance_key, Some(&launch_token))
                    .await;
            });
        }
    }
}

impl Drop for StartupRollbackGuard {
    fn drop(&mut self) {
        if self.armed
            && let Ok(runtime) = RuntimeHandle::try_current()
        {
            let supervisor = self.supervisor.clone();
            runtime.spawn(async move {
                let _ = supervisor.stop(Duration::ZERO).await;
            });
        }
    }
}

struct LifecycleBatchGuard {
    states: Arc<StdMutex<BTreeMap<String, PluginLifecycleStatus>>>,
    instance_keys: Vec<String>,
}

impl Drop for LifecycleBatchGuard {
    fn drop(&mut self) {
        let mut states = self
            .states
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for instance_key in &self.instance_keys {
            states.insert(instance_key.clone(), PluginLifecycleStatus::Stopped);
        }
    }
}

struct AbortOnDropTask {
    handle: TaskJoinHandle<()>,
}

impl AbortOnDropTask {
    fn new(handle: TaskJoinHandle<()>) -> Self {
        Self { handle }
    }

    fn abort(&self) {
        self.handle.abort();
    }
}

impl Drop for AbortOnDropTask {
    fn drop(&mut self) {
        self.abort();
    }
}

#[derive(Clone)]
pub struct PluginProcessSupervisor {
    config: SupervisorConfig,
    security_mode: PluginSecurityMode,
    platform: EnforcementPlatform,
    host_instance_id: String,
    allowlist: Arc<Vec<PathBuf>>,
    processes: Arc<Mutex<BTreeMap<String, ProcessEntry>>>,
    lifecycle_lock: Arc<Mutex<()>>,
    restart_counts: Arc<Mutex<BTreeMap<String, u32>>>,
    enforcement_states: Arc<StdMutex<BTreeMap<String, PluginEnforcement>>>,
    lifecycle_states: Arc<StdMutex<BTreeMap<String, PluginLifecycleStatus>>>,
    active_invocations: Arc<StdMutex<ActiveInvocations>>,
    secret_provider: Arc<Mutex<Option<Arc<dyn HostSecretProvider>>>>,
    capability_provider: Arc<Mutex<Option<Arc<dyn HostCapabilityProvider>>>>,
}

impl PluginProcessSupervisor {
    pub fn new(
        config: SupervisorConfig,
        allowlist: impl IntoIterator<Item = PathBuf>,
    ) -> Result<Self, SupervisorError> {
        Self::new_with_security_mode(config, allowlist, PluginSecurityMode::EnforceSha256)
    }

    pub fn new_with_security_mode(
        config: SupervisorConfig,
        allowlist: impl IntoIterator<Item = PathBuf>,
        security_mode: PluginSecurityMode,
    ) -> Result<Self, SupervisorError> {
        Self::new_with_platform(
            config,
            allowlist,
            security_mode,
            EnforcementPlatform::current(),
        )
    }

    fn new_with_platform(
        config: SupervisorConfig,
        allowlist: impl IntoIterator<Item = PathBuf>,
        security_mode: PluginSecurityMode,
        platform: EnforcementPlatform,
    ) -> Result<Self, SupervisorError> {
        SupervisorConfig::validate(&config)?;
        Ok(Self {
            config,
            security_mode,
            platform,
            host_instance_id: Uuid::new_v4().to_string(),
            allowlist: Arc::new(allowlist.into_iter().collect()),
            processes: Arc::new(Mutex::new(BTreeMap::new())),
            lifecycle_lock: Arc::new(Mutex::new(())),
            restart_counts: Arc::new(Mutex::new(BTreeMap::new())),
            enforcement_states: Arc::new(StdMutex::new(BTreeMap::new())),
            lifecycle_states: Arc::new(StdMutex::new(BTreeMap::new())),
            active_invocations: Arc::new(StdMutex::new(BTreeMap::new())),
            secret_provider: Arc::new(Mutex::new(None)),
            capability_provider: Arc::new(Mutex::new(None)),
        })
    }

    pub fn config(&self) -> &SupervisorConfig {
        &self.config
    }

    pub fn instance_identity(&self, id: &str) -> Result<PluginInstanceIdentity, SupervisorError> {
        let _plugin = self.plugin(id)?;
        #[cfg(feature = "plugin-manager")]
        if let Some(identity) = _plugin.verified_identity() {
            return Ok(self.make_instance_identity(_plugin, identity));
        }
        Err(SupervisorError::InvalidConfig(
            "plugin instance has no manager-verified package identity".into(),
        ))
    }

    pub fn instance_identities(&self) -> Vec<PluginInstanceIdentity> {
        #[cfg(feature = "plugin-manager")]
        {
            self.config
                .plugins
                .iter()
                .filter_map(|plugin| {
                    plugin
                        .verified_identity()
                        .map(|identity| self.make_instance_identity(plugin, identity))
                })
                .collect()
        }
        #[cfg(not(feature = "plugin-manager"))]
        Vec::new()
    }

    #[cfg(feature = "plugin-manager")]
    fn make_instance_identity(
        &self,
        plugin: &PluginConfig,
        identity: &VerifiedPackageIdentity,
    ) -> PluginInstanceIdentity {
        PluginInstanceIdentity {
            package_id: identity.package_id().to_owned(),
            package_version: identity.version().to_owned(),
            artifact_sha256: identity.artifact_sha256().to_owned(),
            target_triple: identity.target_triple().to_owned(),
            host_instance_id: self.host_instance_id.clone(),
            instance_id: self.process_instance_key(plugin),
        }
    }

    fn process_instance_key(&self, plugin: &PluginConfig) -> String {
        let package_key = plugin.package_identity_key();
        if package_key == plugin.id {
            package_key
        } else {
            let identity = format!("{package_key}@host:{}", self.host_instance_id);
            format!(
                "plugin-{}",
                hex::encode(Sha256::digest(identity.as_bytes()))
            )
        }
    }

    fn resolve_instance_key(&self, id: &str) -> Result<String, SupervisorError> {
        if let Some(plugin) = self
            .config
            .plugins
            .iter()
            .find(|plugin| self.process_instance_key(plugin) == id)
        {
            return Ok(self.process_instance_key(plugin));
        }
        let mut matching = self.config.plugins.iter().filter(|plugin| plugin.id == id);
        let Some(plugin) = matching.next() else {
            return Err(SupervisorError::NotRunning { id: id.into() });
        };
        if matching.next().is_some() {
            return Err(SupervisorError::InvalidConfig(
                "plugin id is ambiguous; use the verified instance identity".into(),
            ));
        }
        Ok(self.process_instance_key(plugin))
    }

    pub async fn set_secret_provider(&self, provider: Arc<dyn HostSecretProvider>) {
        *self.secret_provider.lock().await = Some(provider);
    }

    pub async fn set_capability_provider(&self, provider: Arc<dyn HostCapabilityProvider>) {
        *self.capability_provider.lock().await = Some(provider);
    }

    fn set_enforcement_state(&self, id: &str, enforcement: PluginEnforcement) {
        self.enforcement_states
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(id.into(), enforcement);
    }

    fn remove_enforcement_state(&self, id: &str) {
        self.enforcement_states
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(id);
    }

    #[cfg(test)]
    fn allows_unenforced_development(&self) -> bool {
        self.security_mode == PluginSecurityMode::AllowUnverifiedInDevelopment
    }

    fn set_lifecycle_state(&self, instance_key: &str, state: PluginLifecycleStatus) {
        self.lifecycle_states
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(instance_key.into(), state);
    }

    fn is_ready_entry(&self, entry: &ProcessEntry) -> bool {
        entry.lifecycle == ProcessLifecycle::Ready
            && (!entry.enforcement_required || entry.enforcement.unavailable_resource().is_none())
    }

    async fn invalidate_generation(&self, id: &str, expected_generation: Option<&str>) {
        let Ok(instance_key) = self.resolve_instance_key(id) else {
            return;
        };
        let _lifecycle = self.lifecycle_lock.lock().await;
        let mut processes = self.processes.lock().await;
        if !processes.get(&instance_key).is_some_and(|entry| {
            expected_generation.is_none_or(|expected| entry.launch_token.matches(expected))
        }) {
            return;
        }
        let Some(mut entry) = processes.remove(&instance_key) else {
            return;
        };
        drop(processes);
        entry.lifecycle.fail();
        self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Failed);
        self.revoke_plugin_invocations(&instance_key);
        self.remove_enforcement_state(&instance_key);
        let _ = entry.child.start_kill();
        let grace = self
            .plugin(&instance_key)
            .map(|plugin| plugin.limits.startup_timeout.duration())
            .unwrap_or(Duration::from_secs(1));
        let _ = TimeTimeout(grace, entry.child.wait()).await;
        if entry.owns_working_directory {
            cleanup_working_directory(entry.working_directory.clone()).await;
            entry.owns_working_directory = false;
        }
    }

    async fn ensure_ready(&self, id: &str) -> Result<(), SupervisorError> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        self.ensure_ready_locked(id).await
    }

    async fn ensure_ready_locked(&self, id: &str) -> Result<(), SupervisorError> {
        let instance_key = self.resolve_instance_key(id)?;
        let outcome = {
            let mut processes = self.processes.lock().await;
            let entry = processes
                .get_mut(&instance_key)
                .ok_or_else(|| SupervisorError::NotRunning { id: id.into() })?;
            match entry.child.try_wait() {
                Ok(Some(_)) => {
                    entry.lifecycle = ProcessLifecycle::Failed;
                    self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Failed);
                    self.set_enforcement_state(
                        &instance_key,
                        PluginEnforcement::unavailable(self.platform.tier()),
                    );
                    Err(SupervisorError::NotRunning { id: id.into() })
                }
                Err(error) => {
                    entry.lifecycle = ProcessLifecycle::Failed;
                    self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Failed);
                    self.set_enforcement_state(
                        &instance_key,
                        PluginEnforcement::unavailable(self.platform.tier()),
                    );
                    Err(SupervisorError::Process(error))
                }
                Ok(None) if self.is_ready_entry(entry) => Ok(()),
                Ok(None) => Err(SupervisorError::CapabilityUnavailable(
                    "sidecar is not ready".into(),
                )),
            }
        };
        if outcome.is_err() {
            self.revoke_plugin_invocations(&instance_key);
        }
        outcome
    }

    async fn begin_ready_invocation(
        &self,
        id: &str,
        request: &ExecuteNodeRequest,
    ) -> Result<InvocationLease, SupervisorError> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        let instance_key = self.resolve_instance_key(id)?;
        self.ensure_ready_locked(&instance_key).await?;
        self.begin_invocation(&instance_key, request)
    }

    #[cfg(test)]
    async fn mark_test_ready(&self, id: &str) {
        let instance_key = self.resolve_instance_key(id).expect("test plugin identity");
        let mut processes = self.processes.lock().await;
        let entry = processes.get_mut(&instance_key).expect("test process");
        entry.lifecycle = ProcessLifecycle::Ready;
        entry.enforcement = PluginEnforcement::enforced(self.platform.tier());
        self.set_enforcement_state(&instance_key, entry.enforcement);
    }

    pub fn enforcement(&self, id: &str) -> Result<PluginEnforcement, SupervisorError> {
        let instance_key = self.resolve_instance_key(id)?;
        Ok(self
            .enforcement_states
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&instance_key)
            .copied()
            .unwrap_or_else(|| PluginEnforcement::unavailable(self.platform.tier())))
    }

    pub async fn start(&self) -> Result<(), SupervisorError> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        for plugin in &self.config.plugins {
            SidecarAdmission::check(plugin, self.security_mode, self.platform.tier())?;
        }
        let mut rollback = StartupRollbackGuard::new(self.clone());
        self.restart_counts.lock().await.clear();
        let registry_roots = self
            .config
            .plugins
            .iter()
            .map(|plugin| plugin.working_directory.clone())
            .collect::<BTreeSet<_>>();
        for configured_root in registry_roots {
            let root = PrivateRoot::open(configured_root.as_deref())?;
            let registry = PluginPidRegistry::new(root);
            TaskSpawnBlocking(move || registry.sweep_stale())
                .await
                .map_err(|_| {
                    SupervisorError::InvalidConfig(format!(
                        "plugin process registry sweep failed: {error}",
                        error = "<redacted>"
                    ))
                })?;
        }
        for plugin in &self.config.plugins {
            if let Err(error) = self.start_plugin(plugin.clone()).await {
                drop(_lifecycle);
                let _ = self.stop(Duration::ZERO).await;
                rollback.disarm();
                return Err(error);
            }
        }
        rollback.disarm();
        Ok(())
    }

    async fn start_plugin(&self, plugin: PluginConfig) -> Result<(), SupervisorError> {
        let instance_key = self.process_instance_key(&plugin);
        let mut lifecycle_failure =
            LifecycleFailureGuard::new(Arc::clone(&self.lifecycle_states), instance_key.clone());
        SidecarAdmission::check(&plugin, self.security_mode, self.platform.tier())?;
        self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Prepared);
        self.revoke_plugin_invocations(&instance_key);
        self.set_enforcement_state(
            &instance_key,
            PluginEnforcement::unavailable(self.platform.tier()),
        );
        if let Some(mut previous) = self.processes.lock().await.remove(&instance_key) {
            previous.lifecycle = ProcessLifecycle::Stopping;
            let _ = previous.child.start_kill();
            let _ = previous.child.wait().await;
        }
        let launch_token = Uuid::new_v4().to_string();
        let instance_id = Uuid::new_v4().to_string();
        let private_root = PrivateRoot::open(plugin.working_directory.as_deref())?;
        #[cfg(target_os = "linux")]
        let max_memory_mb = plugin.limits.max_memory_mb;
        #[cfg(target_os = "linux")]
        let max_cpu_percent = plugin.limits.max_cpu_percent;
        let prepared_files = self
            .prepare_launch_files(&plugin, &private_root, &instance_id)
            .await?;
        let working_directory = prepared_files.working_directory;
        let mut working_directory_lease = WorkingDirectoryLease::new(working_directory.clone());
        let owns_working_directory = true;
        let executable = prepared_files.executable;
        let network_isolated = plugin.requires_isolation(self.security_mode);
        #[cfg(target_os = "linux")]
        let unshare_path = if network_isolated {
            let launcher = find_unshare_launcher()?;
            probe_network_namespace(&launcher).await?;
            Some(launcher)
        } else {
            None
        };
        #[cfg(not(target_os = "linux"))]
        if network_isolated {
            cleanup_working_directory(working_directory.clone()).await;
            return Err(SupervisorError::CapabilityUnavailable(
                "isolated native plugins require Linux user and network namespaces".into(),
            ));
        }
        #[cfg(not(target_os = "linux"))]
        let unshare_path: Option<PathBuf> = None;

        let (host_listener, host_endpoint, plugin_endpoint, host_callback_port) =
            if network_isolated {
                #[cfg(unix)]
                {
                    let host_path = working_directory.join("host.sock");
                    let plugin_path = working_directory.join("plugin.sock");
                    #[cfg(target_os = "linux")]
                    if host_path.as_os_str().as_bytes().len() >= 108
                        || plugin_path.as_os_str().as_bytes().len() >= 108
                    {
                        cleanup_working_directory(working_directory.clone()).await;
                        return Err(SupervisorError::CapabilityUnavailable(
                            "private plugin socket path exceeds the Linux limit".into(),
                        ));
                    }
                    let listener = match UnixListener::bind(&host_path) {
                        Ok(listener) => listener,
                        Err(error) => {
                            cleanup_working_directory(working_directory.clone()).await;
                            return Err(error.into());
                        }
                    };
                    let expected_peer_uid = FsMetadata(&working_directory)?.uid();
                    (
                        HostListener::Unix(listener, expected_peer_uid),
                        format!("unix:{}", host_path.display()),
                        Some(format!("unix:{}", plugin_path.display())),
                        None,
                    )
                }
                #[cfg(not(unix))]
                {
                    cleanup_working_directory(working_directory.clone()).await;
                    return Err(SupervisorError::CapabilityUnavailable(
                        "Unix sockets are unavailable on this platform".into(),
                    ));
                }
            } else {
                let listener = match TcpListener::bind("127.0.0.1:0").await {
                    Ok(listener) => listener,
                    Err(error) => {
                        cleanup_working_directory(working_directory.clone()).await;
                        return Err(error.into());
                    }
                };
                let endpoint = listener.local_addr()?.to_string();
                let port = listener.local_addr()?.port();
                (
                    HostListener::Tcp(listener),
                    endpoint,
                    plugin.endpoint.clone(),
                    Some(port),
                )
            };
        let plugin_endpoint_port = plugin_endpoint
            .as_deref()
            .and_then(|endpoint| endpoint.parse::<SocketAddr>().ok())
            .map(|address| address.port());

        #[cfg(target_os = "linux")]
        let prepared_enforcement = if plugin.requires_isolation(self.security_mode)
            && self.platform.supports_full_enforcement()
        {
            match TaskSpawnBlocking({
                let plugin_id = plugin.id.clone();
                let working_directory = working_directory.clone();
                let executable = executable.clone();
                let unshare_path = unshare_path.clone();
                move || match unshare_path.as_deref() {
                    Some(launcher) => PreparedEnforcement::prepare_with_network_namespace(
                        &plugin_id,
                        max_memory_mb,
                        max_cpu_percent,
                        &working_directory,
                        &executable,
                        launcher,
                    ),
                    None => PreparedEnforcement::prepare(
                        &plugin_id,
                        max_memory_mb,
                        max_cpu_percent,
                        &working_directory,
                        &executable,
                        host_callback_port.unwrap_or_default(),
                        plugin_endpoint_port,
                    ),
                }
            })
            .await
            .map_err(|_| {
                SupervisorError::InvalidConfig(format!(
                    "enforcement preparation task failed: {error}",
                    error = "<redacted>"
                ))
            })? {
                Ok(prepared) => Some(prepared),
                Err(_) if !plugin.requires_isolation(self.security_mode) => None,
                Err(_) => {
                    cleanup_working_directory(working_directory.clone()).await;
                    return Err(SupervisorError::CapabilityUnavailable(format!(
                        "linux process enforcement is unavailable: {error}",
                        error = "<redacted>"
                    )));
                }
            }
        } else {
            None
        };

        self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Starting);
        let host_resolver = Arc::new(HostResolver {
            supervisor: self.clone(),
            plugin_id: instance_key.clone(),
        });
        let host_server = match host_listener {
            HostListener::Tcp(listener) => {
                let resolver = Arc::clone(&host_resolver);
                AbortOnDropTask::new(tokio::spawn(async move {
                    let _ = PluginHostSecretServer::new(resolver)
                        .serve_listener(listener)
                        .await;
                }))
            }
            #[cfg(unix)]
            HostListener::Unix(listener, expected_peer_uid) => {
                AbortOnDropTask::new(tokio::spawn(async move {
                    let _ = PluginHostSecretServer::new(host_resolver)
                        .serve_unix_listener(listener, expected_peer_uid)
                        .await;
                }))
            }
        };
        let mut command = Command::new(unshare_path.as_deref().unwrap_or(&executable));
        if unshare_path.is_some() {
            command
                .args(["--user", "--map-root-user", "--net", "--"])
                .arg(&executable);
        }
        command
            .env_clear()
            .current_dir(&working_directory)
            .env("FLEKTOR_PLUGIN_ID", &plugin.id)
            .env("FLEKTOR_PLUGIN_PROTOCOL", &plugin.protocol)
            .env("FLEKTOR_PLUGIN_AUTH_TOKEN", &launch_token);
        #[cfg(windows)]
        inherit_system_root(&mut command);
        for (name, value) in &plugin.environment {
            command.env(name, value);
        }
        command
            .env("FLEKTOR_PLUGIN_HOST_ENDPOINT", &host_endpoint)
            .env(
                "FLEKTOR_PLUGIN_TRANSPORT",
                if network_isolated { "unix" } else { "tcp" },
            );
        if let Some(endpoint) = &plugin_endpoint {
            command.env("FLEKTOR_PLUGIN_ENDPOINT", endpoint);
        }
        #[cfg(target_os = "linux")]
        ParentDeathGuard::arm(&mut command);
        #[cfg(target_os = "linux")]
        if let Some(prepared) = &prepared_enforcement {
            prepared.install_in_child(&mut command);
        }
        let child = match command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
        {
            Ok(child) => child,
            Err(error) => {
                host_server.abort();
                cleanup_working_directory(working_directory.clone()).await;
                return Err(error.into());
            }
        };

        let Some(pid) = child.id() else {
            let mut child = child;
            let _ = child.start_kill();
            let _ = child.wait().await;
            host_server.abort();
            cleanup_working_directory(working_directory.clone()).await;
            return Err(SupervisorError::InvalidConfig(
                "sidecar process id is unavailable after launch".into(),
            ));
        };
        let pid_registry = PluginPidRegistry::new(private_root);
        let pid_record = match pid_registry.record(&plugin.id, pid, &working_directory) {
            Ok(record) => record,
            Err(error) => {
                let mut child = child;
                let _ = child.start_kill();
                let _ = child.wait().await;
                host_server.abort();
                cleanup_working_directory(working_directory.clone()).await;
                return Err(error.into());
            }
        };

        #[cfg(target_os = "linux")]
        let linux_generation = prepared_enforcement.map(PreparedEnforcement::commit);
        #[cfg(not(target_os = "linux"))]
        let _ = (host_callback_port, plugin_endpoint_port);

        let enforcement = if plugin.requires_isolation(self.security_mode)
            && self.platform.supports_full_enforcement()
        {
            #[cfg(target_os = "linux")]
            {
                if linux_generation.is_some() {
                    PluginEnforcement::enforced(self.platform.tier())
                } else {
                    PluginEnforcement::unavailable(self.platform.tier())
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                PluginEnforcement::unavailable(self.platform.tier())
            }
        } else {
            PluginEnforcement::unavailable(self.platform.tier())
        };
        self.set_enforcement_state(&instance_key, enforcement);
        let entry = ProcessEntry {
            child,
            plugin_id: plugin.id.clone(),
            launch_token: ConstantTimeToken::new(launch_token),
            working_directory,
            #[cfg(feature = "plugin-manager")]
            plugin_endpoint,
            owns_working_directory,
            host_server,
            lifecycle: ProcessLifecycle::Starting,
            enforcement,
            enforcement_required: plugin.requires_isolation(self.security_mode),
            pid_registry,
            pid_record,
            #[cfg(target_os = "linux")]
            linux_generation,
        };
        let replaced = self.processes.lock().await.insert(instance_key, entry);
        drop(replaced);
        working_directory_lease.release();
        lifecycle_failure.disarm();
        Ok(())
    }

    async fn prepare_launch_files(
        &self,
        plugin: &PluginConfig,
        private_root: &PrivateRoot,
        instance_id: &str,
    ) -> Result<PreparedPluginFiles, SupervisorError> {
        let allowlist = Arc::clone(&self.allowlist);
        let plugin_id = plugin.id.clone();
        let executable_path = plugin.executable.clone();
        let expected_sha256 = plugin.sha256.clone();
        let preparation_instance_id = instance_id.to_owned();
        let preparation_root = private_root.clone();
        let security_mode = self.security_mode;
        TaskSpawnBlocking(move || {
            prepare_plugin_files(
                &plugin_id,
                &executable_path,
                expected_sha256.as_deref(),
                &preparation_root,
                &preparation_instance_id,
                &allowlist,
                security_mode,
            )
        })
        .await
        .map_err(|_| {
            SupervisorError::InvalidConfig(format!(
                "plugin preparation task failed: {error}",
                error = "<redacted>"
            ))
        })?
    }

    pub async fn launch_token(&self, id: &str) -> Option<String> {
        let instance_key = self.resolve_instance_key(id).ok()?;
        self.processes
            .lock()
            .await
            .get(&instance_key)
            .map(|entry| entry.launch_token.expose().to_owned())
    }

    #[cfg(feature = "plugin-manager")]
    pub(super) async fn plugin_endpoint(&self, id: &str) -> Option<String> {
        let instance_key = self.resolve_instance_key(id).ok()?;
        self.processes
            .lock()
            .await
            .get(&instance_key)
            .and_then(|entry| entry.plugin_endpoint.clone())
    }

    pub async fn status(&self, id: &str) -> PluginStatus {
        let instance_key = match self.resolve_instance_key(id) {
            Ok(instance_key) => instance_key,
            Err(SupervisorError::NotRunning { .. }) => {
                return PluginStatus::new(PluginLifecycleStatus::Stopped, self.platform.tier());
            }
            Err(_) => {
                return PluginStatus::new(PluginLifecycleStatus::Failed, self.platform.tier());
            }
        };
        let mut processes = self.processes.lock().await;
        let Some(entry) = processes.get_mut(&instance_key) else {
            let state = self
                .lifecycle_states
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&instance_key)
                .copied()
                .unwrap_or(PluginLifecycleStatus::Stopped);
            return PluginStatus::new(state, self.platform.tier());
        };
        match entry.child.try_wait() {
            Ok(Some(_)) => {
                entry.lifecycle = ProcessLifecycle::Failed;
                #[cfg(target_os = "linux")]
                if let Some(generation) = &entry.linux_generation {
                    generation.cleanup();
                }
                schedule_directory_cleanup(entry.working_directory.clone());
                self.set_enforcement_state(
                    &instance_key,
                    PluginEnforcement::unavailable(self.platform.tier()),
                );
                self.revoke_plugin_invocations(&instance_key);
                self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Failed);
                PluginStatus::new(PluginLifecycleStatus::Failed, self.platform.tier())
            }

            Ok(None) => {
                let state = match entry.lifecycle {
                    ProcessLifecycle::Ready if self.is_ready_entry(entry) => {
                        PluginLifecycleStatus::Healthy
                    }
                    ProcessLifecycle::Stopping => PluginLifecycleStatus::Draining,
                    ProcessLifecycle::Failed => PluginLifecycleStatus::Failed,
                    _ => PluginLifecycleStatus::Starting,
                };
                self.set_lifecycle_state(&instance_key, state);
                PluginStatus::new(state, self.platform.tier())
            }
            Err(_) => {
                entry.lifecycle = ProcessLifecycle::Failed;
                #[cfg(target_os = "linux")]
                if let Some(generation) = &entry.linux_generation {
                    generation.cleanup();
                }
                schedule_directory_cleanup(entry.working_directory.clone());
                self.set_enforcement_state(
                    &instance_key,
                    PluginEnforcement::unavailable(self.platform.tier()),
                );
                self.revoke_plugin_invocations(&instance_key);
                self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Failed);
                PluginStatus::new(PluginLifecycleStatus::Failed, self.platform.tier())
            }
        }
    }

    pub async fn mark_capabilities_verified(&self, id: &str) -> Result<(), SupervisorError> {
        let instance_key = self.resolve_instance_key(id)?;
        let _lifecycle = self.lifecycle_lock.lock().await;
        let mut processes = self.processes.lock().await;
        let entry = processes
            .get_mut(&instance_key)
            .ok_or_else(|| SupervisorError::NotRunning { id: id.into() })?;
        transition(
            &mut entry.lifecycle,
            ProcessLifecycle::Described,
            ProcessLifecycle::CapabilitiesVerified,
            "verify capabilities",
        )
    }

    pub async fn mark_ready(&self, id: &str) -> Result<(), SupervisorError> {
        let instance_key = self.resolve_instance_key(id)?;
        let _lifecycle = self.lifecycle_lock.lock().await;
        let mut processes = self.processes.lock().await;
        let entry = processes
            .get_mut(&instance_key)
            .ok_or_else(|| SupervisorError::NotRunning { id: id.into() })?;
        transition(
            &mut entry.lifecycle,
            ProcessLifecycle::CapabilitiesVerified,
            ProcessLifecycle::EnforcementVerified,
            "verify enforcement",
        )?;
        if let Some(resource) = entry.enforcement.unavailable_resource()
            && entry.enforcement_required
        {
            entry.lifecycle = ProcessLifecycle::CapabilitiesVerified;
            return Err(SupervisorError::CapabilityUnavailable(format!(
                "{resource} resource enforcement is unavailable"
            )));
        }
        match entry.child.try_wait() {
            Ok(Some(_)) => {
                self.revoke_plugin_invocations(&instance_key);
                entry.lifecycle = ProcessLifecycle::Failed;
                self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Failed);
                self.set_enforcement_state(
                    &instance_key,
                    PluginEnforcement::unavailable(self.platform.tier()),
                );
                return Err(SupervisorError::NotRunning { id: id.into() });
            }
            Ok(None) => {}
            Err(error) => {
                self.revoke_plugin_invocations(&instance_key);
                entry.lifecycle = ProcessLifecycle::Failed;
                self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Failed);
                self.set_enforcement_state(
                    &instance_key,
                    PluginEnforcement::unavailable(self.platform.tier()),
                );
                return Err(error.into());
            }
        }
        entry.lifecycle = ProcessLifecycle::Ready;
        self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Healthy);
        Ok(())
    }

    pub async fn restart_unhealthy(&self, id: &str) -> Result<PluginStatus, SupervisorError> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        let instance_key = self.resolve_instance_key(id)?;
        let plugin = self.plugin(id)?.clone();
        let current = self.processes.lock().await.remove(&instance_key);
        self.revoke_plugin_invocations(&instance_key);
        let Some(mut current) = current else {
            self.start_plugin(plugin).await?;
            drop(_lifecycle);
            return Ok(self.status(id).await);
        };

        match current.child.try_wait() {
            Ok(None) => {
                if current.lifecycle == ProcessLifecycle::Ready {
                    current.lifecycle = ProcessLifecycle::CapabilitiesVerified;
                }
                let status = if self.is_ready_entry(&current) {
                    PluginStatus::new(PluginLifecycleStatus::Healthy, self.platform.tier())
                } else {
                    PluginStatus::new(PluginLifecycleStatus::Starting, self.platform.tier())
                };
                self.set_lifecycle_state(&instance_key, status.state);
                self.set_enforcement_state(&instance_key, current.enforcement);
                self.processes
                    .lock()
                    .await
                    .insert(instance_key.clone(), current);
                return Ok(status);
            }
            Ok(Some(_)) => {}
            Err(error) => {
                drop(current);
                self.set_enforcement_state(
                    &instance_key,
                    PluginEnforcement::unavailable(self.platform.tier()),
                );
                self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Failed);
                return Err(error.into());
            }
        }
        self.set_lifecycle_state(&instance_key, PluginLifecycleStatus::Failed);
        drop(current);
        self.set_enforcement_state(
            &instance_key,
            PluginEnforcement::unavailable(self.platform.tier()),
        );

        let mut restart_counts = self.restart_counts.lock().await;
        let restarts = restart_counts.entry(instance_key).or_default();
        if *restarts >= plugin.restart.max_restarts {
            return Ok(PluginStatus::new(
                PluginLifecycleStatus::Failed,
                self.platform.tier(),
            ));
        }
        *restarts += 1;
        drop(restart_counts);
        TimeSleep(plugin.restart.backoff.duration()).await;
        self.start_plugin(plugin).await?;
        drop(_lifecycle);
        Ok(self.status(id).await)
    }

    pub async fn stop(&self, grace: Duration) -> Result<(), SupervisorError> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        self.active_invocations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        {
            let mut processes = self.processes.lock().await;
            for (instance_key, entry) in processes.iter_mut() {
                entry.lifecycle = ProcessLifecycle::Stopping;
                self.set_lifecycle_state(instance_key, PluginLifecycleStatus::Draining);
            }
        }
        let entries = mem::take(&mut *self.processes.lock().await);
        let lifecycle_completion = LifecycleBatchGuard {
            states: Arc::clone(&self.lifecycle_states),
            instance_keys: entries.keys().cloned().collect(),
        };
        let mut first_error = None;
        for (id, mut entry) in entries {
            let _ = entry.child.start_kill();
            let wait = entry.child.wait();
            let wait_result = TimeTimeout(grace, wait).await;
            #[cfg(target_os = "linux")]
            if let Some(generation) = &entry.linux_generation {
                generation.cleanup();
            }
            if entry.owns_working_directory {
                cleanup_working_directory(entry.working_directory.clone()).await;
                entry.owns_working_directory = false;
            }
            match wait_result {
                Err(_) if first_error.is_none() => first_error = Some(SupervisorError::Timeout),
                Ok(Err(error)) if first_error.is_none() => {
                    first_error = Some(error.into());
                }
                _ => {}
            }
            self.remove_enforcement_state(&id);
        }
        self.enforcement_states
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        drop(lifecycle_completion);
        first_error.map_or(Ok(()), Err)
    }

    pub fn validate_request(
        &self,
        id: &str,
        request: &ExecuteNodeRequest,
    ) -> Result<(), SupervisorError> {
        let plugin = self.plugin(id)?;
        request.validate_payload(plugin.limits.max_payload_bytes)?;
        Ok(())
    }

    pub fn validate_response(
        &self,
        id: &str,
        response: &ExecuteNodeResponse,
    ) -> Result<(), SupervisorError> {
        let plugin = self.plugin(id)?;
        response.validate_payload(plugin.limits.max_payload_bytes)?;
        Ok(())
    }

    pub async fn handshake<T: PluginTransport>(
        &self,
        id: &str,
        transport: &T,
        request: HandshakeRequest,
    ) -> Result<HandshakeResponse, SupervisorError> {
        let plugin = self.plugin(id)?;
        let instance_key = self.resolve_instance_key(id)?;
        let expected_generation = self
            .launch_token(&instance_key)
            .await
            .ok_or_else(|| SupervisorError::NotRunning { id: id.into() })?;
        let mut failure_guard = GenerationFailureGuard::new(
            self.clone(),
            instance_key.clone(),
            expected_generation.clone(),
        );
        #[cfg(feature = "plugin-manager")]
        if let Some(identity) = plugin.verified_identity()
            && (request.package_id != identity.package_id()
                || request.package_version != identity.version())
        {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(SupervisorError::InvalidConfig(
                "plugin handshake request does not match the verified package identity".into(),
            ));
        }
        let expected_nonce = request.nonce.clone();
        let expected_version = request.package_version.clone();
        let required_features = request.required_features.clone();
        let response = match TimeTimeout(
            plugin.limits.startup_timeout.duration(),
            transport.handshake(request),
        )
        .await
        {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                self.invalidate_generation(&instance_key, Some(&expected_generation))
                    .await;
                return Err(error);
            }
            Err(_) => {
                self.invalidate_generation(&instance_key, Some(&expected_generation))
                    .await;
                return Err(SupervisorError::Timeout);
            }
        };
        if response.plugin_id != plugin.id {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(SupervisorError::InvalidConfig(
                "plugin handshake returned a different id".into(),
            ));
        }
        if response.protocol != PROTOCOL_NAME {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(SupervisorError::ProtocolMismatch {
                expected: PROTOCOL_NAME.into(),
                actual: response.protocol,
            });
        }
        if !expected_nonce.is_empty() && response.nonce != expected_nonce {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(SupervisorError::InvalidConfig(
                "plugin handshake did not echo the launch nonce".into(),
            ));
        }
        let verified_version: Option<&str> = {
            #[cfg(feature = "plugin-manager")]
            {
                plugin
                    .verified_identity()
                    .map(|identity| identity.version())
            }
            #[cfg(not(feature = "plugin-manager"))]
            {
                None
            }
        };
        if (!expected_version.is_empty() && response.version != expected_version)
            || verified_version.is_some_and(|version| response.version != version)
        {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(SupervisorError::InvalidConfig(
                "plugin handshake returned a different package version".into(),
            ));
        }
        if let Some(feature) = required_features
            .iter()
            .find(|feature| !response.capabilities.iter().any(|value| value == *feature))
        {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(SupervisorError::CapabilityUnavailable(feature.clone()));
        }
        let _lifecycle = self.lifecycle_lock.lock().await;
        let mut processes = self.processes.lock().await;
        let entry = processes
            .get_mut(&instance_key)
            .ok_or_else(|| SupervisorError::NotRunning { id: id.into() })?;
        if !entry.launch_token.matches(&expected_generation) {
            return Err(SupervisorError::NotRunning { id: id.into() });
        }
        transition(
            &mut entry.lifecycle,
            ProcessLifecycle::Starting,
            ProcessLifecycle::Authenticated,
            "authenticate",
        )?;
        failure_guard.disarm();
        Ok(response)
    }

    pub async fn describe<T: PluginTransport>(
        &self,
        id: &str,
        transport: &T,
        request: DescribeRequest,
    ) -> Result<DescribeResponse, SupervisorError> {
        let plugin = self.plugin(id)?;
        let instance_key = self.resolve_instance_key(id)?;
        let expected_generation = self
            .launch_token(id)
            .await
            .ok_or_else(|| SupervisorError::NotRunning { id: id.into() })?;
        let mut failure_guard = GenerationFailureGuard::new(
            self.clone(),
            instance_key.clone(),
            expected_generation.clone(),
        );
        let expected_package_id = request.package_id.clone();
        let expected_package_version = request.package_version.clone();
        #[cfg(feature = "plugin-manager")]
        if let Some(identity) = plugin.verified_identity()
            && (identity.package_id() != expected_package_id
                || identity.version() != expected_package_version)
        {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(SupervisorError::InvalidConfig(
                "plugin Describe request does not match the verified package identity".into(),
            ));
        }
        let response = match TimeTimeout(
            plugin.limits.request_timeout.duration(),
            transport.describe(request),
        )
        .await
        {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                self.invalidate_generation(&instance_key, Some(&expected_generation))
                    .await;
                return Err(error);
            }
            Err(_) => {
                self.invalidate_generation(&instance_key, Some(&expected_generation))
                    .await;
                return Err(SupervisorError::Timeout);
            }
        };
        if response.package_id != expected_package_id
            || response.package_version != expected_package_version
        {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(SupervisorError::InvalidConfig(
                "plugin Describe returned a different package identity".into(),
            ));
        }
        if let Err(error) = response.validate_payload(plugin.limits.max_payload_bytes) {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(error.into());
        }
        let verification = plugin.expected_descriptors_sha256.as_deref().map_or_else(
            || response.verify_digest(),
            |digest| response.verify_signed_digest(digest),
        );
        if let Err(error) = verification {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Err(error.into());
        }
        let _lifecycle = self.lifecycle_lock.lock().await;
        let mut processes = self.processes.lock().await;
        let entry = processes
            .get_mut(&instance_key)
            .ok_or_else(|| SupervisorError::NotRunning { id: id.into() })?;
        if !entry.launch_token.matches(&expected_generation) {
            return Err(SupervisorError::NotRunning { id: id.into() });
        }
        transition(
            &mut entry.lifecycle,
            ProcessLifecycle::Authenticated,
            ProcessLifecycle::Described,
            "describe",
        )?;
        failure_guard.disarm();
        Ok(response)
    }

    pub async fn health<T: PluginTransport>(
        &self,
        id: &str,
        transport: &T,
    ) -> Result<HealthCheckResponse, SupervisorError> {
        let plugin = self.plugin(id)?;
        let instance_key = self.resolve_instance_key(id)?;
        let expected_generation = self
            .launch_token(&instance_key)
            .await
            .ok_or_else(|| SupervisorError::NotRunning { id: id.into() })?;
        let mut failure_guard = GenerationFailureGuard::new(
            self.clone(),
            instance_key.clone(),
            expected_generation.clone(),
        );
        let response = match TimeTimeout(
            plugin.limits.request_timeout.duration(),
            transport.health(HealthCheckRequest {
                plugin_id: plugin.id.clone(),
            }),
        )
        .await
        {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                self.invalidate_generation(&instance_key, Some(&expected_generation))
                    .await;
                return Err(error);
            }
            Err(_) => {
                self.invalidate_generation(&instance_key, Some(&expected_generation))
                    .await;
                return Err(SupervisorError::Timeout);
            }
        };
        if !response.ready || self.ensure_ready(id).await.is_err() {
            self.invalidate_generation(&instance_key, Some(&expected_generation))
                .await;
            return Ok(HealthCheckResponse {
                ready: false,
                message: "sidecar is not ready or resource enforcement is unavailable".into(),
            });
        }
        failure_guard.disarm();
        Ok(response)
    }

    pub async fn execute<T: PluginTransport>(
        &self,
        id: &str,
        transport: &T,
        request: ExecuteNodeRequest,
    ) -> Result<ExecuteNodeResponse, SupervisorError> {
        self.validate_request(id, &request)?;
        let plugin = self.plugin(id)?;
        let lease = self.begin_ready_invocation(id, &request).await?;
        let mut request = request;
        request.invocation_token = lease.invocation_token().to_owned();
        let response = TimeTimeout(
            plugin.limits.request_timeout.duration(),
            transport.execute(request),
        )
        .await
        .map_err(|_| SupervisorError::Timeout);
        let response = response??;
        self.validate_response(id, &response)?;
        Ok(response)
    }

    pub async fn execute_stream<T: PluginTransport>(
        &self,
        id: &str,
        transport: &T,
        request: ExecuteNodeRequest,
    ) -> Result<Vec<ExecuteEvent>, SupervisorError> {
        self.validate_request(id, &request)?;
        let plugin = self.plugin(id)?;
        let lease = self.begin_ready_invocation(id, &request).await?;
        let mut request = request;
        request.invocation_token = lease.invocation_token().to_owned();
        let events = TimeTimeout(
            plugin.limits.request_timeout.duration(),
            transport.execute_stream(request),
        )
        .await
        .map_err(|_| SupervisorError::Timeout);
        let events = events??;
        ExecuteEvent::validate_stream(
            &events,
            MAX_EXECUTE_EVENTS,
            MAX_EXECUTE_BUFFER_BYTES,
            plugin.limits.max_payload_bytes,
        )?;
        ExecuteEvent::terminal_response(&events, plugin.limits.max_payload_bytes)?;
        Ok(events)
    }

    pub async fn resolve_secret<T: PluginTransport>(
        &self,
        id: &str,
        transport: &T,
        handle: impl Into<String>,
    ) -> Result<ResolveSecretResponse, SupervisorError> {
        let plugin = self.plugin(id)?;
        let handle = handle.into();
        if handle.trim().is_empty() {
            return Err(SupervisorError::InvalidConfig(
                "secret handle must not be empty".into(),
            ));
        }
        TimeTimeout(
            plugin.limits.request_timeout.duration(),
            transport.resolve_secret(ResolveSecretRequest { handle }),
        )
        .await
        .map_err(|_| SupervisorError::Timeout)?
    }

    pub async fn shutdown<T: PluginTransport>(
        &self,
        id: &str,
        transport: &T,
        request: ShutdownRequest,
    ) -> Result<ShutdownResponse, SupervisorError> {
        let plugin = self.plugin(id)?;
        TimeTimeout(
            plugin.limits.request_timeout.duration(),
            transport.shutdown(request),
        )
        .await
        .map_err(|_| SupervisorError::Timeout)?
    }

    fn plugin(&self, id: &str) -> Result<&PluginConfig, SupervisorError> {
        let instance_key = self.resolve_instance_key(id)?;
        self.config
            .plugins
            .iter()
            .find(|plugin| self.process_instance_key(plugin) == instance_key)
            .ok_or_else(|| SupervisorError::NotRunning { id: id.into() })
    }

    fn begin_invocation(
        &self,
        plugin_id: &str,
        request: &ExecuteNodeRequest,
    ) -> Result<InvocationLease, SupervisorError> {
        let plugin = self.plugin(plugin_id)?;
        if request.hermetic
            && plugin.execution_policy == Some(ComponentExecutionPolicy::TrustedNative)
        {
            return Err(SupervisorError::CapabilityUnavailable(
                "hermetic invocation requires isolated component execution".into(),
            ));
        }
        if request.invocation_id.trim().is_empty() {
            return Err(SupervisorError::InvalidConfig(
                "plugin invocation_id is required for secret resolution".into(),
            ));
        }
        let key = (plugin_id.to_owned(), request.invocation_id.clone());
        let invocation_token = ConstantTimeToken::new(Uuid::new_v4().to_string());
        let mut active_invocations = self
            .active_invocations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match active_invocations.entry(key.clone()) {
            Entry::Occupied(_) => {
                return Err(SupervisorError::InvalidConfig(
                    "plugin invocation_id is already active".into(),
                ));
            }
            Entry::Vacant(entry) => {
                entry.insert(ActiveInvocation {
                    invocation_token: invocation_token.clone(),
                    secret_handles: request.secret_handles.iter().cloned().collect(),
                    capabilities: request.capabilities.iter().cloned().collect(),
                    hermetic: request.hermetic,
                    egress_policy_json: request.egress_policy_json.clone(),
                });
            }
        }
        drop(active_invocations);
        Ok(InvocationLease {
            active_invocations: Arc::clone(&self.active_invocations),
            key,
            invocation_token,
        })
    }

    fn revoke_plugin_invocations(&self, plugin_id: &str) {
        self.active_invocations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .retain(|(active_plugin_id, _), _| active_plugin_id != plugin_id);
    }

    async fn resolve_host_secret(
        &self,
        request: PluginHostResolveSecretRequest,
    ) -> Result<Vec<u8>, tonic::Status> {
        let instance_key = self
            .resolve_instance_key(&request.plugin_id)
            .map_err(|_| tonic::Status::permission_denied("secret access denied"))?;
        let launch_token = self.launch_token(&instance_key).await;
        let authorized_token = self
            .processes
            .lock()
            .await
            .get(&instance_key)
            .map(|entry| entry.launch_token.clone());
        if launch_token.is_none()
            || !authorized_token
                .as_ref()
                .is_some_and(|token| token.matches(&request.auth_token))
        {
            return Err(tonic::Status::permission_denied("secret access denied"));
        }
        let allowed = self
            .active_invocations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&(instance_key.clone(), request.invocation_id.clone()))
            .is_some_and(|invocation| {
                invocation
                    .invocation_token
                    .matches(&request.invocation_token)
                    && invocation.secret_handles.contains(&request.handle)
            });
        let permitted = self
            .plugin(&instance_key)
            .is_ok_and(|plugin| plugin.secret_permissions.contains(&request.handle));
        authorize_secret_request(&request, authorized_token.as_ref(), allowed, permitted)?;
        let provider = self
            .secret_provider
            .lock()
            .await
            .clone()
            .ok_or_else(|| tonic::Status::permission_denied("secret access denied"))?;
        let package_id = self
            .plugin(&instance_key)
            .map_err(|_| tonic::Status::permission_denied("secret access denied"))?
            .id
            .clone();
        let secret = provider
            .resolve_for(&package_id, &request.invocation_id, &request.handle)
            .await
            .map_err(|_| tonic::Status::permission_denied("secret access denied"))?;
        Ok(secret)
    }

    async fn invoke_host_capability(
        &self,
        request: CapabilityInvocation,
    ) -> Result<CapabilityResult, tonic::Status> {
        let instance_key = self
            .resolve_instance_key(&request.plugin_id)
            .map_err(|_| tonic::Status::permission_denied("capability access denied"))?;
        let provider = self.capability_provider.lock().await.clone();
        let egress_capability = capability_uses_egress(provider.as_deref(), &request.capability);
        let authorized_token = self
            .processes
            .lock()
            .await
            .get(&instance_key)
            .map(|entry| entry.launch_token.clone());
        let authorized = authorized_token
            .as_ref()
            .is_some_and(|token| token.matches(&request.auth_token));
        let invocation = self
            .active_invocations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&(instance_key.clone(), request.invocation_id.clone()))
            .cloned();
        let invocation_bound = invocation.as_ref().is_some_and(|active| {
            active.invocation_token.matches(&request.invocation_token)
                && active.hermetic == request.hermetic
                && active.egress_policy_json == request.egress_policy_json
        });
        let capability_declared = invocation
            .as_ref()
            .is_some_and(|active| active.capabilities.contains(&request.capability));
        let package_declared = self
            .plugin(&instance_key)
            .ok()
            .is_some_and(|plugin| plugin.capabilities.contains(&request.capability));
        let hermetic_network_denied = invocation
            .as_ref()
            .is_some_and(|active| active.hermetic && egress_capability);
        // Both checks precede provider invocation so a caller cannot use the callback as an
        // alternate network path around the activity's hermetic posture or host policy.
        let unavailable_network_policy =
            !request.hermetic && egress_capability && request.egress_policy_json.is_empty();
        if !authorized || invocation.is_none() || !invocation_bound {
            return Err(tonic::Status::permission_denied("capability access denied"));
        }
        if !capability_declared || !package_declared || request.capability.trim().is_empty() {
            return Err(tonic::Status::not_found("capability is missing"));
        }
        if hermetic_network_denied || unavailable_network_policy {
            return Err(tonic::Status::permission_denied("capability access denied"));
        }
        if request.operation.trim().is_empty()
            || request.idempotency_key.trim().is_empty()
            || request.payload.len() > MAX_PAYLOAD_BYTES
        {
            return Err(tonic::Status::permission_denied("capability access denied"));
        }
        if !is_schema_digest(&request.request_schema_digest)
            || !is_schema_digest(&request.response_schema_digest)
        {
            return Err(tonic::Status::failed_precondition(
                "capability schema digest is incompatible",
            ));
        }
        if let Some((expected_request, expected_response)) =
            capability_schema_digests(&request.capability)
            && (request.request_schema_digest != expected_request
                || request.response_schema_digest != expected_response)
        {
            return Err(tonic::Status::failed_precondition(
                "capability schema digest is incompatible",
            ));
        }
        let package_id = self
            .plugin(&instance_key)
            .map_err(|_| tonic::Status::permission_denied("capability access denied"))?
            .id
            .clone();
        let provider = provider
            .ok_or_else(|| tonic::Status::unavailable("capability provider unavailable"))?;
        let mut request = request;
        request.plugin_id = package_id;
        provider.invoke(request).await
    }
}

#[async_trait]
pub trait PluginTransport: Send + Sync {
    async fn handshake(
        &self,
        request: HandshakeRequest,
    ) -> Result<HandshakeResponse, SupervisorError>;
    async fn execute(
        &self,
        request: ExecuteNodeRequest,
    ) -> Result<ExecuteNodeResponse, SupervisorError>;
    async fn health(
        &self,
        request: HealthCheckRequest,
    ) -> Result<HealthCheckResponse, SupervisorError>;

    async fn resolve_secret(
        &self,
        _request: ResolveSecretRequest,
    ) -> Result<ResolveSecretResponse, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("ResolveSecret"))
    }

    async fn describe(
        &self,
        _request: DescribeRequest,
    ) -> Result<DescribeResponse, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("Describe"))
    }

    async fn execute_stream(
        &self,
        request: ExecuteNodeRequest,
    ) -> Result<Vec<ExecuteEvent>, SupervisorError> {
        let response = self.execute(request).await?;
        Ok(vec![ExecuteEvent {
            progress: None,
            complete: response.complete,
            suspend: response.suspend,
            fail: response.fail,
        }])
    }

    async fn shutdown(
        &self,
        _request: ShutdownRequest,
    ) -> Result<ShutdownResponse, SupervisorError> {
        Err(SupervisorError::UnsupportedOperation("Shutdown"))
    }
}

/// Passes the Windows directory to a sidecar whose environment was cleared.
///
/// Windows loads its socket provider from this directory. Without it a process cannot listen.
#[cfg(windows)]
#[expect(
    clippy::disallowed_methods,
    reason = "The value is a fixed property of the operating system, not configuration."
)]
fn inherit_system_root(command: &mut Command) {
    if let Some(root) = EnvVarOs("SystemRoot") {
        command.env("SystemRoot", root);
    }
}

#[cfg(test)]
mod tests;
