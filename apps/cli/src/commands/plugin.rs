use clap::{Args, Subcommand};
use flektor_host::plugin_host::{
    DescribeRequest, ExecuteNodeRequest, ExecuteNodeResponse, ExtensionExecutionMode,
    HandshakeRequest, HealthCheckResponse, LoopbackPluginTransport, PROTOCOL_NAME, PluginConfig,
    PluginProcessSupervisor, PluginSecurityMode, ResumeSignal, SupervisorConfig,
};
use flektor_host::plugin_manager::{
    ConsentDisclosure, ConsentPlatform, InstalledPlugin, PluginArtifactLane, PluginConsent,
    PluginConsentKey, PluginConsentStore, PluginInstallAdmission, PluginInstaller,
    PluginPackageManifest, PluginVersionRef, RegistryMode,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use uuid::Uuid;

use crate::commands::plugin_author::PluginAuthorCommand;
use crate::context::{ResolvedContext, TargetKind};
use crate::operation_error::OperationError;
use crate::plugin_registry::PluginRegistryTransport;
use crate::providers::FirstPartyHostCapabilityProvider;
use crate::session::Session;
use crate::ui::console::Confirmation;

#[derive(Clone, Debug, Subcommand)]
pub enum PluginCommand {
    /// List the installed plugins
    List(PluginListArgs),
    /// Show the identity and permissions of a package
    Inspect(PluginInspectArgs),
    /// Install a package after you accept its permissions
    #[command(
        after_help = "Examples:\n  flektorctl plugin install example-0.1.0.tar.zst\n  flektorctl plugin install example-0.1.0.tar.zst --accept-permissions-hash <SHA256>"
    )]
    Install(PluginInstallArgs),
    /// Run one operator of a package
    #[command(
        after_help = "Examples:\n  flektorctl plugin run ./example --operator EXAMPLE.PLUGIN:RUN --input '{\"id\": 7}'"
    )]
    Run(PluginRunArgs),
    /// Commands that need no context
    #[command(flatten)]
    Author(PluginAuthorCommand),
}

#[derive(Clone, Debug, Args)]
pub struct PluginListArgs {
    /// Directory with the installed plugins [default: the one of the local context]
    #[arg(long)]
    pub root: Option<PathBuf>,
}

#[derive(Clone, Debug, Args)]
pub struct PluginInspectArgs {
    /// Installed package directory, or its manifest.json
    pub package_path: PathBuf,
}

#[derive(Clone, Debug, Args)]
pub struct PluginInstallArgs {
    /// Package archive
    pub archive: PathBuf,
    /// Directory to install into [default: the one of the local context]
    #[arg(long)]
    pub root: Option<PathBuf>,
    /// Accept the permissions with this hash, for scripts
    #[arg(long, value_name = "SHA256")]
    pub accept_permissions_hash: Option<String>,
    /// Trusted Ed25519 key of the registry index beside the archive
    #[arg(long, value_name = "HEX")]
    pub trust_root_key: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct PluginRunArgs {
    /// Installed package directory
    pub package_path: PathBuf,
    /// Operator to run [default: the only one in the package]
    #[arg(long)]
    pub operator: Option<String>,
    /// Input as JSON
    #[arg(long, value_name = "JSON")]
    pub input: Option<String>,
}

impl PluginCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::List(_) => "plugin list",
            Self::Inspect(_) => "plugin inspect",
            Self::Install(_) => "plugin install",
            Self::Run(_) => "plugin run",
            Self::Author(command) => command.name(),
        }
    }
}

pub async fn execute(
    session: &mut Session<'_, '_>,
    command: PluginCommand,
) -> Result<Value, OperationError> {
    match command {
        PluginCommand::List(args) => list(&session.context()?, args),
        PluginCommand::Inspect(args) => inspect(&args.package_path),
        PluginCommand::Install(args) => install(session, args),
        PluginCommand::Run(args) => run(&session.context()?, args).await,
        PluginCommand::Author(command) => command.execute().await,
    }
}

fn list(context: &ResolvedContext, args: PluginListArgs) -> Result<Value, OperationError> {
    let root = plugin_root(context, args.root)?;
    let installer = PluginInstaller::new(&root);
    let plugins = installer
        .list_installed()
        .map_err(OperationError::from)
        .map(|plugins| plugins.iter().map(installed_summary).collect::<Vec<_>>())?;
    Ok(json!({"root": root, "plugins": plugins}))
}

fn inspect(path: &Path) -> Result<Value, OperationError> {
    let manifest_path = if path.is_dir() {
        path.join("manifest.json")
    } else {
        path.to_path_buf()
    };
    let manifest_bytes = fs::read(&manifest_path).map_err(|source| OperationError::Io {
        path: manifest_path.clone(),
        source,
    })?;
    let manifest: PluginPackageManifest =
        serde_json::from_slice(&manifest_bytes).map_err(|source| OperationError::Json {
            path: manifest_path.clone(),
            source,
        })?;
    manifest.validate().map_err(OperationError::from)?;
    if path.is_dir() {
        let (root, package) = installed_identity(path, &manifest)?;
        PluginInstaller::new(root)
            .verify_installed(&package)
            .map_err(OperationError::from)?;
    }
    Ok(manifest_summary(&manifest, path))
}

fn install(
    session: &mut Session<'_, '_>,
    args: PluginInstallArgs,
) -> Result<Value, OperationError> {
    let root = plugin_root(&session.context()?, args.root)?;
    let archive_name = args
        .archive
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or(OperationError::Usage("plugin archive name is required"))?;
    let archive_root = args
        .archive
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let transport = PluginRegistryTransport {
        mode: RegistryMode::Offline,
        index_path: archive_root.join("index.json"),
        signature_path: archive_root.join("index.json.sig"),
        archive_root,
    };
    let archive = transport.load_archive_bytes(archive_name)?;
    let signed_index_present = require_complete_index_signature_pair(
        transport.index_path.is_file(),
        transport.signature_path.is_file(),
    )?;
    let signed_index = signed_index_present
        .then(|| transport.load_index_bytes())
        .transpose()?;
    if !signed_index_present && args.trust_root_key.is_some() {
        return Err(OperationError::Usage(
            "--trust-root-key requires index.json and index.json.sig beside the archive",
        ));
    }
    let installer = PluginInstaller::new(&root);
    let mut consent_registry = "local_unverified".to_owned();
    let (manifest, verified_index) = if let Some((index_bytes, signature)) = signed_index {
        let public_key = args.trust_root_key.as_deref().ok_or({
            OperationError::Usage(
                "a signed plugin index requires --trust-root-key with a trusted Ed25519 public key",
            )
        })?;
        let verified = transport.verify_index(&root, &index_bytes, &signature, public_key)?;
        verified.registry_id().clone_into(&mut consent_registry);
        let manifest = installer
            .verify_indexed_tar_zst(&verified, archive_name, &archive)
            .map_err(OperationError::from)?;
        (manifest, Some(verified))
    } else {
        (
            installer
                .inspect_tar_zst(&archive)
                .map_err(OperationError::from)?,
            None,
        )
    };
    PluginInstallAdmission::current()
        .plan_install(manifest.lane, verified_index.is_some())
        .map_err(OperationError::from)?;
    // The permissions are part of the consent, so --quiet does not hide them.
    session
        .console
        .raw_message(&render_permissions_consent_summary(&manifest)?);
    let consent_disclosure = ConsentDisclosure::for_target(&manifest.target_triple);
    let consent_key = PluginConsentKey::for_manifest(&manifest).map_err(OperationError::from)?;
    let consent_store = PluginConsentStore::new(root.join("consents"));
    let persisted_consent = consent_store
        .find(&consent_registry, &consent_key, ConsentPlatform::current())
        .map_err(OperationError::from)?
        .filter(|consent| consent.disclosure == consent_disclosure);
    let needs_interactive_confirmation = persisted_consent.is_none()
        && (args.accept_permissions_hash.is_none() || consent_disclosure.is_some());
    let interactive = session.console.terminal.interactive;
    let interactive_confirmation = if needs_interactive_confirmation && interactive {
        Some(session.console.confirm(&Confirmation {
            title: "Install this plugin with the permissions shown above",
            details: &[],
            typed: None,
        })?)
    } else {
        None
    };
    let expected_hash = &consent_key.normalized_permissions_sha256;
    let accepted_hash = if persisted_consent.is_some() {
        if args
            .accept_permissions_hash
            .as_deref()
            .is_some_and(|accepted| accepted != expected_hash)
        {
            return Err(OperationError::Usage(
                "--accept-permissions-hash does not match the normalized package permissions",
            ));
        }
        expected_hash.clone()
    } else {
        resolve_permissions_consent(
            expected_hash,
            args.accept_permissions_hash.as_deref(),
            interactive_confirmation,
            consent_disclosure,
        )?
    };
    if persisted_consent.is_none() {
        let consent = PluginConsent::approved_for_current_install(
            consent_key,
            consent_registry,
            consent_disclosure,
        )
        .map_err(OperationError::from)?;
        consent_store.save(&consent).map_err(OperationError::from)?;
    }
    let installed_path = if let Some(index) = verified_index.as_ref() {
        installer
            .install_verified_indexed_tar_zst_with_consent(
                index,
                archive_name,
                &archive,
                &accepted_hash,
            )
            .map_err(OperationError::from)?
    } else {
        installer
            .install_tar_zst_with_consent(&archive, &accepted_hash)
            .map_err(OperationError::from)?
    };
    let result = inspect(&installed_path)?;
    Ok(json!({
        "root": root,
        "path": installed_path,
        "package": result,
        "integrityVerified": true,
        "registryMode": transport.mode,
        "trust": if verified_index.is_some() { "signed_registry" } else { "local_unverified" },
    }))
}

fn render_permissions_consent_summary(
    manifest: &PluginPackageManifest,
) -> Result<String, OperationError> {
    let permissions = manifest
        .permissions
        .normalized()
        .map_err(OperationError::from)?;
    let permissions =
        serde_json::to_string_pretty(&permissions).map_err(|_| OperationError::Output)?;
    let hash = manifest.permissions_hash().map_err(OperationError::from)?;
    let disclosure = ConsentDisclosure::for_target(&manifest.target_triple)
        .map(ConsentDisclosure::statement)
        .map(|statement| format!("\n{statement}"))
        .unwrap_or_default();
    Ok(format!(
        "Plugin: {}@{}\nNormalized permissions:\n{permissions}\nPermissions hash: {hash}{disclosure}",
        manifest.package_id, manifest.version
    ))
}

fn require_complete_index_signature_pair(
    index_exists: bool,
    signature_exists: bool,
) -> Result<bool, OperationError> {
    match (index_exists, signature_exists) {
        (true, true) => Ok(true),
        (false, false) => Ok(false),
        _ => Err(OperationError::Usage(
            "plugin registry index and signature must be supplied together",
        )),
    }
}

fn resolve_permissions_consent(
    expected_hash: &str,
    accepted_hash: Option<&str>,
    interactive_confirmation: Option<bool>,
    disclosure: Option<ConsentDisclosure>,
) -> Result<String, OperationError> {
    if disclosure.is_some() {
        return match (accepted_hash, interactive_confirmation) {
            (Some(accepted), _) if accepted != expected_hash => Err(OperationError::Usage(
                "--accept-permissions-hash does not match the normalized package permissions",
            )),
            (_, Some(true)) => Ok(expected_hash.to_owned()),
            (_, Some(false)) => Err(OperationError::Usage("plugin installation declined")),
            (_, None) => Err(OperationError::Usage(
                "native sidecar installation on this platform requires interactive acceptance of the no-isolation disclosure",
            )),
        };
    }
    match (accepted_hash, interactive_confirmation) {
        (Some(accepted), _) if accepted == expected_hash => Ok(expected_hash.to_owned()),
        (Some(_), _) => Err(OperationError::Usage(
            "--accept-permissions-hash does not match the normalized package permissions",
        )),
        (None, Some(true)) => Ok(expected_hash.to_owned()),
        (None, Some(false)) => Err(OperationError::Usage("plugin installation declined")),
        (None, None) => Err(OperationError::Usage(
            "non-interactive installation requires --accept-permissions-hash with the hash of the displayed permissions",
        )),
    }
}

async fn run(_context: &ResolvedContext, args: PluginRunArgs) -> Result<Value, OperationError> {
    let (root, package) = inspect_identity(&args.package_path)?;
    let installer = PluginInstaller::new(root);
    let manifest = installer
        .verify_installed(&package)
        .map_err(OperationError::from)?;
    let executable = installer
        .verified_executable_path(&package)
        .map_err(OperationError::from)?;
    let executable_digest =
        manifest
            .files
            .get(&manifest.executable)
            .cloned()
            .ok_or(OperationError::Usage(
                "plugin manifest has no executable digest",
            ))?;
    let operator = args
        .operator
        .or_else(|| manifest.operators.first().map(|item| item.kind.clone()))
        .ok_or(OperationError::Usage("plugin package has no operators"))?;
    let input = serde_json::from_str(args.input.as_deref().unwrap_or("{}"))
        .map_err(|error| OperationError::json_argument("--input", &error))?;
    let session = run_sidecar(
        &manifest,
        executable,
        executable_digest,
        &[(operator.clone(), input)],
    )
    .await?;
    Ok(json!({
        "packageId": manifest.package_id,
        "version": manifest.version,
        "operator": operator,
        "health": session.health,
        "descriptorsSha256": session.descriptors_sha256,
        "response": session.first_response(),
    }))
}

/// What one supervised sidecar process returned for a list of calls.
pub(super) struct SidecarSession {
    pub(super) descriptors_sha256: String,
    pub(super) responses: Vec<ExecuteNodeResponse>,
    health: HealthCheckResponse,
}

impl SidecarSession {
    /// The first response with its JSON payload decoded from the wire bytes.
    fn first_response(&self) -> Value {
        let Some(response) = self.responses.first() else {
            return Value::Null;
        };
        let payloads = [
            ("complete", &response.complete),
            ("suspend", &response.suspend),
            ("fail", &response.fail),
        ];
        payloads
            .into_iter()
            .filter_map(|(outcome, payload)| {
                let payload = payload.as_deref()?;
                let value: Value = serde_json::from_slice(payload)
                    .unwrap_or_else(|_| String::from_utf8_lossy(payload).into_owned().into());
                Some((outcome.to_owned(), value))
            })
            .collect()
    }

    async fn call(
        supervisor: &PluginProcessSupervisor,
        plugin_id: &str,
        endpoint: &str,
        manifest: &PluginPackageManifest,
        calls: &[(String, Value)],
    ) -> Result<Self, OperationError> {
        let token = supervisor
            .launch_token(plugin_id)
            .await
            .ok_or(OperationError::Usage(
                "plugin host did not expose a launch token",
            ))?;
        let transport = connect_with_retry(endpoint, token.clone()).await?;
        let nonce = Uuid::new_v4().to_string();
        supervisor
            .handshake(
                plugin_id,
                &transport,
                HandshakeRequest {
                    protocol: PROTOCOL_NAME.into(),
                    host_version: env!("CARGO_PKG_VERSION").into(),
                    package_id: manifest.package_id.clone(),
                    package_version: manifest.version.clone(),
                    nonce: nonce.clone(),
                    required_features: vec!["execute".into()],
                },
            )
            .await
            .map_err(OperationError::sidecar)?;
        let described = supervisor
            .describe(
                plugin_id,
                &transport,
                DescribeRequest {
                    package_id: manifest.package_id.clone(),
                    package_version: manifest.version.clone(),
                },
            )
            .await
            .map_err(OperationError::sidecar)?;
        supervisor
            .mark_capabilities_verified(plugin_id)
            .await
            .map_err(OperationError::sidecar)?;
        supervisor
            .mark_ready(plugin_id)
            .await
            .map_err(OperationError::sidecar)?;
        let health = supervisor
            .health(plugin_id, &transport)
            .await
            .map_err(OperationError::sidecar)?;
        if !health.ready {
            return Err(OperationError::sidecar(
                "the plugin host reported not ready",
            ));
        }
        let mut responses = Vec::with_capacity(calls.len());
        for (operator, input) in calls {
            let response = supervisor
                .execute(
                    plugin_id,
                    &transport,
                    ExecuteNodeRequest {
                        execution_id: "flektorctl-plugin-smoke".into(),
                        invocation_id: Uuid::new_v4().to_string(),
                        invocation_token: String::new(),
                        node_id: "plugin-smoke".into(),
                        extension_id: manifest.package_id.clone(),
                        extension_version: manifest.version.clone(),
                        attempt: 1,
                        deadline_ms: 30_000,
                        idempotency_key: Uuid::new_v4().to_string(),
                        hermetic: false,
                        egress_policy_json: Vec::new(),
                        resolved_input: serde_json::to_vec(input)
                            .map_err(OperationError::sidecar)?,
                        extension_state: b"{}".to_vec(),
                        resume_signal: ResumeSignal::default(),
                        capabilities: Vec::new(),
                        redacted_context: b"{}".to_vec(),
                        secret_handles: Vec::new(),
                        operator_kind: operator.clone(),
                        schema_version: 1,
                        traceparent: String::new(),
                        tracestate: String::new(),
                        baggage: String::new(),
                    },
                )
                .await
                .map_err(OperationError::sidecar)?;
            responses.push(response);
        }
        Ok(Self {
            descriptors_sha256: described.descriptors_sha256,
            responses,
            health,
        })
    }
}

/// Starts the sidecar, sends the calls in order, and stops it, also after a failure.
pub(super) async fn run_sidecar(
    manifest: &PluginPackageManifest,
    executable: PathBuf,
    executable_digest: String,
    calls: &[(String, Value)],
) -> Result<SidecarSession, OperationError> {
    let endpoint = available_plugin_endpoint()?;
    // Describe returns this id as the package id, so both must be equal.
    let plugin_id = manifest.package_id.clone();
    let mut plugin = PluginConfig::new(plugin_id.clone(), executable.clone());
    plugin.protocol = PROTOCOL_NAME.into();
    plugin.sha256 = Some(executable_digest);
    plugin.capabilities = manifest
        .operators
        .iter()
        .flat_map(|operator| operator.required_ports.iter().cloned())
        .collect();
    // The Host sets this only for verified installs. Without it the process reports version 1.0.0.
    plugin
        .environment
        .insert("FLEKTOR_PLUGIN_VERSION".into(), manifest.version.clone());
    plugin.endpoint = Some(endpoint.clone());
    plugin.execution_mode = ExtensionExecutionMode::Grpc;
    let config = SupervisorConfig {
        plugins: vec![plugin],
    };
    let supervisor = PluginProcessSupervisor::new_with_security_mode(
        config,
        [executable.clone()],
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    )
    .map_err(OperationError::sidecar)?;
    let provider = FirstPartyHostCapabilityProvider::try_new().map_err(OperationError::sidecar)?;
    supervisor.set_capability_provider(Arc::new(provider)).await;
    supervisor.start().await.map_err(OperationError::sidecar)?;
    let result = SidecarSession::call(&supervisor, &plugin_id, &endpoint, manifest, calls).await;
    let stopped = supervisor
        .stop(Duration::from_secs(5))
        .await
        .map_err(OperationError::sidecar);
    match (result, stopped) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(error)) => Err(error),
        (Err(error), Err(_)) => Err(error),
    }
}

async fn connect_with_retry(
    endpoint: &str,
    token: String,
) -> Result<LoopbackPluginTransport, OperationError> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match LoopbackPluginTransport::connect(format!("http://{endpoint}"), token.clone()).await {
            Ok(transport) => return Ok(transport),
            Err(_error) if Instant::now() < deadline => sleep(Duration::from_millis(25)).await,
            Err(error) => return Err(OperationError::sidecar(error)),
        }
    }
}

fn plugin_root(
    context: &ResolvedContext,
    explicit: Option<PathBuf>,
) -> Result<PathBuf, OperationError> {
    if let Some(root) = explicit {
        return Ok(root);
    }
    if context.kind == TargetKind::Grpc {
        return Err(OperationError::Usage(
            "plugin commands require a local package path or a local context",
        ));
    }
    Ok(context
        .data_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from(".flektor"))
        .join("plugins"))
}

fn inspect_identity(path: &Path) -> Result<(PathBuf, PluginVersionRef), OperationError> {
    if !path.is_dir() {
        return Err(OperationError::Usage(
            "the installed plugin path is not a directory",
        ));
    }
    let manifest_path = path.join("manifest.json");
    let bytes = fs::read(&manifest_path).map_err(|source| OperationError::Io {
        path: manifest_path.clone(),
        source,
    })?;
    let manifest: PluginPackageManifest =
        serde_json::from_slice(&bytes).map_err(|source| OperationError::Json {
            path: manifest_path,
            source,
        })?;
    manifest.validate().map_err(OperationError::from)?;
    installed_identity(path, &manifest)
}

fn installed_identity(
    path: &Path,
    manifest: &PluginPackageManifest,
) -> Result<(PathBuf, PluginVersionRef), OperationError> {
    let target = if manifest.lane == PluginArtifactLane::Wasm {
        "wasm32-wasi".into()
    } else {
        manifest.target_triple.clone()
    };
    let package = PluginVersionRef::new(
        manifest.package_id.clone(),
        manifest.version.clone(),
        target,
    )
    .map_err(OperationError::from)?;
    let root = if manifest.lane == PluginArtifactLane::Wasm {
        path.parent()
            .and_then(Path::parent)
            .ok_or(OperationError::Usage("invalid installed plugin path"))?
    } else {
        path.parent()
            .and_then(Path::parent)
            .and_then(Path::parent)
            .ok_or(OperationError::Usage("invalid installed plugin path"))?
    };
    Ok((root.to_path_buf(), package))
}

fn installed_summary(plugin: &InstalledPlugin) -> Value {
    json!({
        "packageId": plugin.package.package_id,
        "version": plugin.package.version,
        "targetTriple": plugin.package.target_triple,
        "state": plugin.state,
        "active": plugin.active,
        "pinned": plugin.pinned,
        "installedAt": plugin.installed_at,
    })
}

pub(super) fn manifest_summary(manifest: &PluginPackageManifest, path: &Path) -> Value {
    let digest = serde_json::to_vec(manifest)
        .map(|bytes| format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
        .unwrap_or_else(|_| "sha256:invalid".into());
    let capabilities = manifest
        .operators
        .iter()
        .flat_map(|operator| operator.required_ports.iter().cloned())
        .collect::<BTreeSet<_>>();
    json!({
        "path": path,
        "packageId": manifest.package_id,
        "version": manifest.version,
        "targetTriple": manifest.target_triple,
        "lane": manifest.lane,
        "digest": digest,
        "permissionsHash": manifest.permissions_hash().ok(),
        "permissions": manifest.permissions,
        "capabilities": capabilities,
        "operators": manifest.operators,
        "provenance": manifest.provenance,
    })
}

fn available_plugin_endpoint() -> Result<String, OperationError> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|source| OperationError::Io {
        path: PathBuf::from("127.0.0.1:0"),
        source,
    })?;
    let address = listener.local_addr().map_err(|source| OperationError::Io {
        path: PathBuf::from("127.0.0.1:0"),
        source,
    })?;
    drop(listener);
    Ok(address.to_string())
}

#[cfg(test)]
mod tests {
    use super::{PluginListArgs, list};
    use crate::commands::plugin::{
        inspect, plugin_root, render_permissions_consent_summary,
        require_complete_index_signature_pair, resolve_permissions_consent,
    };
    use crate::context::{ResolvedContext, TargetKind};
    use crate::host_error::CliExitCode;
    use crate::operation_error::OperationError;
    use flektor_host::plugin_manager::{
        ConsentDisclosure, ConsentPlatform, NativePluginPackageInput, OperatorDescriptor,
        PluginArtifactLane, PluginError, PluginInstallAdmission, PluginInstallPlatformTier,
        PluginPackageManifest, PluginPermissions, PluginProvenance,
    };
    use flektor_plugin_sdk::ComponentExecutionPolicy;
    use serde_json::json;
    use std::collections::BTreeSet;
    use std::env::temp_dir as EnvTempDir;
    use std::fs;
    use std::path::PathBuf;
    use uuid::Uuid;

    fn local_context(data_dir: PathBuf) -> ResolvedContext {
        ResolvedContext {
            name: None,
            kind: TargetKind::Local,
            endpoint: "http://127.0.0.1:50051".into(),
            token: None,
            admin_endpoint: None,
            admin_token: None,
            organization: Some("test-org".into()),
            project: "default".into(),
            environment: "default".into(),
            run_id: "run-0".into(),
            data_dir: Some(data_dir),
            endpoint_was_explicit: false,
        }
    }

    fn temporary_root() -> PathBuf {
        EnvTempDir().join(format!("flektorctl-plugin-test-{}", Uuid::new_v4()))
    }

    #[test]
    fn unsigned_native_install_on_a_trusted_only_platform_reports_the_refusal() {
        // Arrange
        let admission = PluginInstallAdmission::new(PluginInstallPlatformTier::TrustedOnly);

        // Act
        let error = admission
            .plan_install(PluginArtifactLane::Native, false)
            .map_err(OperationError::from)
            .expect_err("unsigned native package");

        // Assert
        assert!(
            error
                .to_string()
                .starts_with("PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED: ")
        );
        assert_eq!(error.exit_code(), CliExitCode::Usage);
    }

    #[test]
    fn invalid_package_details_stay_redacted() {
        // Arrange
        let source = PluginError::Invalid("private value".into());

        // Act
        let error = OperationError::from(source);

        // Assert
        assert_eq!(error.to_string(), "invalid plugin package: <redacted>");
    }

    #[test]
    fn grpc_plugin_root_requires_an_explicit_local_root() {
        // Arrange
        let context = ResolvedContext {
            name: None,
            kind: TargetKind::Grpc,
            endpoint: "https://engine.example".into(),
            token: Some("secret".into()),
            admin_endpoint: None,
            admin_token: None,
            organization: Some("test-org".into()),
            project: "default".into(),
            environment: "default".into(),
            run_id: "run-0".into(),
            data_dir: None,
            endpoint_was_explicit: true,
        };

        // Act
        let result = plugin_root(&context, None);

        // Assert
        let error = result.expect_err("remote plugin root must be rejected");
        assert!(matches!(&error, OperationError::Usage(_)));
        assert_eq!(
            error.to_string(),
            "plugin commands require a local package path or a local context"
        );
    }

    #[test]
    fn inspect_reports_manifest_identity_and_security_metadata() {
        // Arrange
        let root = temporary_root();
        let executable = root.join("source-plugin");
        fs::create_dir_all(&root).expect("test root");
        fs::write(&executable, b"plugin executable").expect("test executable");
        let operator = OperatorDescriptor {
            kind: "EXAMPLE.PLUGIN:RUN".into(),
            schema_version: 1,
            label: "Run".into(),
            description: "Run".into(),
            category: "example".into(),
            icon: "example".into(),
            config_schema: json!({}).as_object().cloned().unwrap_or_default(),
            output_schema: json!({}).as_object().cloned().unwrap_or_default(),
            graph_rules: json!({}).as_object().cloned().unwrap_or_default(),
            capabilities: vec!["execute".into()],
            required_ports: vec!["artifact".into()],
            required_assets: Vec::new(),
            ..Default::default()
        };
        let (manifest, _files) =
            PluginPackageManifest::native_from_executable(NativePluginPackageInput {
                package_id: "example-plugin".into(),
                version: "1.0.0".into(),
                target_triple: "x86_64-unknown-linux-gnu".into(),
                executable: "bin/plugin".into(),
                executable_path: executable,
                execution_profile: ComponentExecutionPolicy::TrustedNative,
                engine_compatibility: "^1.0.0".into(),
                protocol_compatibility: "^1".into(),
                permissions: PluginPermissions {
                    filesystem_read: vec!["./data".into()],
                    ..PluginPermissions::default()
                },
                capabilities: BTreeSet::new(),
                operators: vec![operator],
                provenance: PluginProvenance::new(
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "https://github.com/flektor-io/flektor",
                    "flektor-plugin-publication/1",
                )
                .expect("provenance"),
            })
            .expect("manifest");
        let manifest_path = root.join("manifest.json");
        fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&manifest).expect("serialize manifest"),
        )
        .expect("write manifest");

        // Act
        let result = inspect(&manifest_path).expect("inspect package manifest");

        // Assert
        assert_eq!(result["packageId"], "example-plugin");
        assert_eq!(
            result["provenance"]["builder"],
            "flektor-plugin-publication/1"
        );
        assert_eq!(result["version"], "1.0.0");
        assert_eq!(result["permissions"]["filesystemRead"][0], "./data");
        assert_eq!(result["capabilities"][0], "artifact");
        assert!(
            result["digest"]
                .as_str()
                .is_some_and(|value| value.starts_with("sha256:"))
        );
        fs::remove_dir_all(root).expect("cleanup test root");
    }

    #[test]
    fn local_install_requires_exact_permission_hash_or_interactive_acceptance() {
        let expected = format!("sha256:{}", "a".repeat(64));
        assert_eq!(
            resolve_permissions_consent(&expected, Some(&expected), None, None)
                .expect("explicit hash accepted"),
            expected
        );
        assert!(resolve_permissions_consent(&expected, Some("sha256:wrong"), None, None).is_err());
        assert!(resolve_permissions_consent(&expected, None, Some(true), None).is_ok());
        assert!(resolve_permissions_consent(&expected, None, Some(false), None).is_err());
        assert!(resolve_permissions_consent(&expected, None, None, None).is_err());
    }

    #[test]
    fn local_install_requires_interactive_no_isolation_acknowledgement() {
        // Arrange
        let expected = format!("sha256:{}", "a".repeat(64));
        let disclosure = ConsentDisclosure::for_target("x86_64-pc-windows-msvc");

        // Act
        let hash_only = resolve_permissions_consent(&expected, Some(&expected), None, disclosure);
        let interactive =
            resolve_permissions_consent(&expected, Some(&expected), Some(true), disclosure);

        // Assert
        assert!(hash_only.is_err());
        assert_eq!(interactive.expect("interactive disclosure"), expected);
    }

    #[test]
    fn local_permission_review_prints_identity_normalized_permissions_and_hash() {
        let manifest = PluginPackageManifest {
            schema: "flektor.plugin-package/v1".into(),
            package_id: "demo".into(),
            version: "1.2.3".into(),
            target_triple: "x86_64-pc-windows-msvc".into(),
            lane: PluginArtifactLane::Native,
            execution_profile: ComponentExecutionPolicy::TrustedNative,
            executable: "bin/plugin".into(),
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1".into(),
            permissions: PluginPermissions {
                network: vec![" api.example.test ".into(), "api.example.test".into()],
                ..PluginPermissions::default()
            },
            capabilities: BTreeSet::new(),
            operators: Vec::new(),
            files: Default::default(),
            provenance: PluginProvenance::new(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "https://github.com/flektor-io/flektor",
                "test-builder",
            )
            .unwrap(),
            environment_requirements: Default::default(),
        };

        let summary = render_permissions_consent_summary(&manifest).unwrap();
        assert!(summary.contains("Plugin: demo@1.2.3"));
        assert!(summary.contains("api.example.test"));
        assert_eq!(
            summary.matches("api.example.test").count(),
            1,
            "normalized permissions collapse duplicates"
        );
        assert!(summary.contains(&manifest.permissions_hash().unwrap()));
        assert!(
            summary.contains(
                ConsentDisclosure::NoResourceAndFilesystemIsolation {
                    platform: ConsentPlatform::Windows
                }
                .statement()
            )
        );
    }

    #[test]
    fn local_install_requires_index_and_signature_sidecars_as_a_pair() {
        assert!(!require_complete_index_signature_pair(false, false).unwrap());
        assert!(require_complete_index_signature_pair(true, true).unwrap());
        assert!(require_complete_index_signature_pair(true, false).is_err());
        assert!(require_complete_index_signature_pair(false, true).is_err());
    }

    #[test]
    fn list_uses_the_local_context_plugin_root() {
        // Arrange
        let root = temporary_root();
        let context = local_context(root.clone());

        // Act
        let result = list(&context, PluginListArgs { root: None }).expect("list plugins");

        // Assert
        assert_eq!(result["root"], json!(root.join("plugins")));
        assert_eq!(result["plugins"], json!([]));
    }
}
