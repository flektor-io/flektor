#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_provider_aws_s3::package as s3_package;
use flektor_provider_http::package as http_package;
use ring::rand::SystemRandom as RandSystemRandom;
use std::collections::{BTreeMap, BTreeSet};
use std::env::consts::ARCH as EnvConstsARCH;
use std::env::temp_dir as EnvTempDir;
use std::error::Error as ErrorError;
use std::fs::read_dir as FsReadDir;
use std::io::Error as IoError;
use std::io::{Cursor, Write};
use std::path::Path as PathPath;
use std::path::PathBuf;
use std::process::id as ProcessId;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use zstd::stream::encode_all as StreamEncodeAll;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::ports::{ScopeGrant, SwappableEgressAuthorizer};
use flektor_host::embedded_host::ScopedControlCredential;
use flektor_host::host::HostBuilder;
use flektor_host::plugin_host::{
    ActivatedPluginSet, PluginActivation, PluginActivationSpec, PluginLifecycleStatus,
    PluginProcessSupervisor, PluginSecurityMode,
};
use flektor_host::plugin_manager::{
    ConsentDisclosure, NativePluginPackageInput, PluginArtifact, PluginArtifactLane,
    PluginArtifactMode, PluginConsent, PluginConsentKey, PluginIndex, PluginIndexEntry,
    PluginInstaller, PluginPackageManifest, PluginPackageMetadata, PluginPackageType,
    PluginPermissions, PluginProvenance, PluginTrustStore, PluginVersionRef, RootStatus, TrustRoot,
    VerifiedPluginIndex,
};
use flektor_host::remote_definition::SystemEgressResolver;
use flektor_hosting_testkit::{
    FaultBehavior, FaultyHttpServer, FixtureS3Server, S3FixtureCredentials,
};
use flektor_plugin_sdk::{
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityProvider, ComponentExecutionPolicy,
    ConnectorPackage, ConnectorServices, DescriptorDigest, EffectClass, EffectDeclaration,
    HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY, Invocation, OperatorDescriptor,
    OperatorError, S3_TRANSFER_CAPABILITY, SecretHandleResolver, StaticConnectorPackage,
};
use flektor_provider_aws_s3::AwsS3Provider;
use flektor_provider_http::HttpProvider;
use flektor_sdk::host::AdminRole;
use flektor_sdk::host::native::HostServer;
use flektor_sdk::runtime::{FlektorRuntime, RuntimeBuilder};
use flektor_sdk::{EgressPolicy, ExecutionResult, Flektor, OriginRule, Scope};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as AsyncMutex;
use url::Url;

static SIDECAR_TURN: AsyncMutex<()> = AsyncMutex::const_new(());

const REGISTRY_ID: &str = "connector-activation-test-registry";
const ASSET_NAME: &str = "activation-sidecar.tar.zst";
const PACKAGE_ID: &str = "test.activation.sidecar";
const EXECUTABLE: &str = "bin/sidecar";
const S3_ACCESS_KEY: &str = "connector-activation-access-key";
const S3_SECRET_KEY: &str = "connector-activation-secret-key";

struct SignedSidecarFixture {
    index: VerifiedPluginIndex,
    archive: Vec<u8>,
    consent: PluginConsent,
    target_triple: String,
}

fn operator_descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: "TEST.ACTIVATION:ECHO".into(),
        schema_version: 1,
        config_schema: serde_json::from_value(json!({"type":"object"}))
            .expect("valid config schema"),
        output_schema: serde_json::from_value(json!({"type":"object"}))
            .expect("valid output schema"),
        error_codes: vec!["TEST.ACTIVATION.RETRY".into()],
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..OperatorDescriptor::default()
    }
}

fn signed_sidecar_fixture() -> SignedSidecarFixture {
    signed_sidecar_fixture_for(PACKAGE_ID, operator_descriptor())
}

fn signed_sidecar_fixture_for(
    package_id: &str,
    descriptor: OperatorDescriptor,
) -> SignedSidecarFixture {
    let target_triple = current_target_triple();
    let executable_path = PathBuf::from(env!("CARGO_BIN_EXE_connector_sidecar_fixture"));
    let (manifest, files) =
        PluginPackageManifest::native_from_executable(NativePluginPackageInput {
            package_id: package_id.into(),
            version: "1.0.0".into(),
            target_triple: target_triple.clone(),
            executable: EXECUTABLE.into(),
            executable_path,
            execution_profile: ComponentExecutionPolicy::TrustedNative,
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1".into(),
            permissions: PluginPermissions::default(),
            capabilities: Default::default(),
            operators: vec![descriptor],
            provenance: PluginProvenance::new(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "https://github.com/flektor-io/flektor",
                "connector-activation-test-fixture",
            )
            .expect("fixture provenance"),
        })
        .expect("native fixture manifest");
    signed_fixture_from_manifest(manifest, files, "test.activation", ASSET_NAME, Vec::new())
}

fn signed_provider_fixture(
    package: &dyn ConnectorPackage,
    executable_path: PathBuf,
    asset_name: &str,
    secret_permissions: &[&str],
) -> SignedSidecarFixture {
    let target_triple = current_target_triple();
    let connector_manifest = package.manifest();
    let operators = package
        .operators()
        .iter()
        .map(|operator| operator.descriptor.clone())
        .collect::<Vec<_>>();
    let capabilities = operators
        .iter()
        .flat_map(|operator| {
            operator.capabilities.iter().cloned().chain(
                operator
                    .capability_requirements
                    .iter()
                    .map(|requirement| requirement.name.clone()),
            )
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let permissions = PluginPermissions {
        secrets: secret_permissions.iter().map(ToString::to_string).collect(),
        ..PluginPermissions::default()
    };
    let (manifest, files) =
        PluginPackageManifest::native_from_executable(NativePluginPackageInput {
            package_id: connector_manifest.package_id.clone(),
            version: connector_manifest.version.clone(),
            target_triple: target_triple.clone(),
            executable: EXECUTABLE.into(),
            executable_path,
            execution_profile: ComponentExecutionPolicy::TrustedNative,
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1".into(),
            permissions,
            capabilities: capabilities.iter().cloned().collect(),
            operators,
            provenance: PluginProvenance::new(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "https://github.com/flektor-io/flektor",
                "connector-activation-provider-fixture",
            )
            .expect("first-party fixture provenance"),
        })
        .expect("first-party provider manifest");
    signed_fixture_from_manifest(
        manifest,
        files,
        &connector_manifest.namespace,
        asset_name,
        capabilities,
    )
}

fn signed_fixture_from_manifest(
    manifest: PluginPackageManifest,
    files: BTreeMap<String, Vec<u8>>,
    namespace: &str,
    asset_name: &str,
    capabilities: Vec<String>,
) -> SignedSidecarFixture {
    let target_triple = manifest.target_triple.clone();
    let archive = package_archive(&manifest, &files);
    let manifest_bytes = serde_json::to_vec(&manifest).expect("manifest JSON");
    let descriptor_digest = DescriptorDigest::from_descriptors(&manifest.operators)
        .expect("descriptor digest")
        .as_str()
        .to_owned();
    let artifact = PluginArtifact {
        lane: PluginArtifactLane::Native,
        profile: ComponentExecutionPolicy::TrustedNative,
        mode: PluginArtifactMode::Sidecar,
        target_triple: Some(target_triple.clone()),
        executable_path: manifest.executable.clone(),
        executable_sha256: manifest.files[EXECUTABLE].clone(),
        asset_name: asset_name.into(),
        download_url: format!("https://example.invalid/{asset_name}"),
        mirror_urls: Vec::new(),
        sha256: format!("sha256:{}", hex::encode(Sha256::digest(&archive))),
        compressed_size: archive.len() as u64,
        unpacked_size: manifest_bytes.len() as u64
            + files
                .values()
                .map(|contents| contents.len() as u64)
                .sum::<u64>(),
        capabilities: capabilities.clone(),
        permissions: manifest.permissions.clone(),
        operator_descriptors_digest: descriptor_digest.clone(),
    };
    let entry = PluginIndexEntry {
        namespace: namespace.into(),
        package_id: manifest.package_id.clone(),
        version: manifest.version.clone(),
        engine_compatibility: manifest.engine_compatibility.clone(),
        protocol_compatibility: manifest.protocol_compatibility.clone(),
        metadata: PluginPackageMetadata {
            package_type: PluginPackageType::Connector,
            license: "MIT".into(),
            provenance: manifest.provenance.clone(),
            contract_compatibility: "^1.0.0".into(),
            abi_compatibility: "^1.0.0".into(),
            dependencies: Vec::new(),
            adapter_descriptor: None,
        },
        artifacts: vec![artifact],
        permissions_hash: manifest
            .permissions_hash()
            .expect("manifest permissions hash"),
        operator_descriptors_digest: descriptor_digest,
        operator_kinds: manifest
            .operators
            .iter()
            .map(|operator| operator.kind.clone())
            .collect(),
    };
    let consent_key = PluginConsentKey::for_index(&entry).expect("fixture consent key");
    let now = Utc::now();
    let plugin_index = PluginIndex::for_registry(
        REGISTRY_ID,
        "1.0.0",
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        now,
        now + ChronoDuration::hours(1),
        vec![entry],
    )
    .expect("fixture index");
    let signed_index = serde_json::to_vec(&plugin_index).expect("serialized index");
    let key_pkcs8 =
        Ed25519KeyPair::generate_pkcs8(&RandSystemRandom::new()).expect("fixture signing key");
    let signer = Ed25519KeyPair::from_pkcs8(key_pkcs8.as_ref()).expect("fixture signer");
    let root = TrustRoot {
        id: "connector-activation-fixture-root".into(),
        public_key: signer.public_key().as_ref().to_vec(),
        status: RootStatus::Active,
        not_after: None,
    };
    let index = PluginTrustStore::new(vec![root])
        .verify_index(
            REGISTRY_ID,
            &signed_index,
            signer.sign(&signed_index).as_ref(),
        )
        .expect("cryptographically verified fixture index");
    let consent = PluginConsent::approved_for_current_install(
        consent_key,
        REGISTRY_ID,
        ConsentDisclosure::for_target(&target_triple),
    )
    .expect("fixture operator consent");

    SignedSidecarFixture {
        index,
        archive,
        consent,
        target_triple,
    }
}

fn package_archive(manifest: &PluginPackageManifest, files: &BTreeMap<String, Vec<u8>>) -> Vec<u8> {
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        append_tar_file(
            &mut builder,
            "manifest.json",
            &serde_json::to_vec(manifest).expect("manifest JSON"),
            0o644,
        );
        for (path, contents) in files {
            append_tar_file(
                &mut builder,
                path,
                contents,
                if path == EXECUTABLE { 0o755 } else { 0o644 },
            );
        }
        builder.finish().expect("finish package tar");
    }
    StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package archive")
}

fn append_tar_file<W: Write>(
    builder: &mut tar::Builder<W>,
    path: &str,
    contents: &[u8],
    mode: u32,
) {
    let mut header = tar::Header::new_gnu();
    header.set_size(contents.len() as u64);
    header.set_mode(mode);
    header.set_cksum();
    builder
        .append_data(&mut header, path, contents)
        .expect("append package file");
}

fn current_target_triple() -> String {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    return format!("{}-unknown-linux-gnu", EnvConstsARCH);
    #[cfg(all(target_os = "linux", target_env = "musl"))]
    return format!("{}-unknown-linux-musl", EnvConstsARCH);
    #[cfg(target_os = "macos")]
    return format!("{}-apple-darwin", EnvConstsARCH);
    #[cfg(all(target_os = "windows", target_env = "msvc"))]
    return format!("{}-pc-windows-msvc", EnvConstsARCH);
    #[cfg(all(target_os = "windows", target_env = "gnu"))]
    return format!("{}-pc-windows-gnu", EnvConstsARCH);
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    format!("{}-unknown", EnvConstsARCH)
}

struct FixtureSecrets;

impl SecretHandleResolver for FixtureSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        let value = match handle {
            "access-key" => S3_ACCESS_KEY,
            "secret-key" => S3_SECRET_KEY,
            _ => {
                return Err(OperatorError::capability_unauthorized(handle));
            }
        };
        Ok(value.as_bytes().to_vec())
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization != "connector-activation-test" {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        self.resolve(handle)
    }
}

struct RecordingCapabilityInvoker {
    inner: Arc<dyn CapabilityInvoker>,
    calls: AtomicUsize,
    last_error: Mutex<Option<String>>,
}

impl RecordingCapabilityInvoker {
    fn new(inner: Arc<dyn CapabilityInvoker>) -> Self {
        Self {
            inner,
            calls: AtomicUsize::new(0),
            last_error: Mutex::new(None),
        }
    }

    fn evidence(&self) -> String {
        let last_error = self
            .last_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .unwrap_or_else(|| "none".into());
        format!(
            "{} host capability callbacks; last provider error code {last_error}",
            self.calls.load(Ordering::Relaxed)
        )
    }
}

#[async_trait]
impl CapabilityInvoker for RecordingCapabilityInvoker {
    async fn invoke(
        &self,
        capability: &str,
        input: serde_json::Value,
    ) -> Result<serde_json::Value, OperatorError> {
        self.inner.invoke(capability, input).await
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<serde_json::Value, OperatorError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let error = OperatorError::capability_unauthorized("egress");
        let policy = serde_json::from_slice::<EgressPolicy>(&request.context.egress_policy_json)
            .map_err(|_| error.clone())?;
        let destination = request
            .input
            .get("url")
            .or_else(|| request.input.get("endpoint"))
            .and_then(serde_json::Value::as_str)
            .and_then(|value| Url::parse(value).ok())
            .ok_or_else(|| error.clone())?;
        policy.validate_url(&destination).map_err(|_| error)?;
        match self.inner.invoke_with_context(request).await {
            Ok(output) => Ok(output),
            Err(error) => {
                *self
                    .last_error
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(error.code.clone());
                Err(error)
            }
        }
    }
}

fn fixture_egress_policy(endpoint: &str) -> Result<Vec<u8>, Box<dyn ErrorError>> {
    let url = Url::parse(endpoint)?;
    let host = url
        .host_str()
        .ok_or_else(|| IoError::other("fixture endpoint has no host"))?;
    let policy = EgressPolicy {
        allowed_origins: BTreeSet::from([OriginRule::new(url.scheme(), host, url.port())]),
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    Ok(serde_json::to_vec(&policy)?)
}

async fn start_fixture(
    fixture: SignedSidecarFixture,
    cache_root: &PathPath,
) -> Result<ActivatedPluginSet, Box<dyn ErrorError>> {
    let spec = prepare_fixture(fixture, cache_root)?;
    Ok(PluginActivation::start(
        vec![spec],
        PluginSecurityMode::EnforceSha256,
        Duration::from_secs(30),
    )
    .await?)
}

async fn activate_fixture(
    fixture: SignedSidecarFixture,
    cache_root: &PathPath,
) -> Result<(StaticConnectorPackage, Arc<PluginProcessSupervisor>), Box<dyn ErrorError>> {
    let (packages, supervisor) = start_fixture(fixture, cache_root).await?.into_parts();
    let (_, package) = packages
        .into_iter()
        .next()
        .ok_or_else(|| IoError::other("activation did not stage a connector package"))?;
    Ok((package, supervisor))
}

fn prepare_fixture(
    fixture: SignedSidecarFixture,
    cache_root: &PathPath,
) -> Result<PluginActivationSpec, Box<dyn ErrorError>> {
    let installer = PluginInstaller::new(cache_root.join("installed"));
    let package = &fixture.index.index().packages[0];
    let asset_name = &package.artifacts[0].asset_name;
    installer.install_verified_indexed_tar_zst_with_trust(
        &fixture.index,
        asset_name,
        &fixture.archive,
        &fixture.consent,
    )?;
    let package_ref = PluginVersionRef::new(
        &package.package_id,
        &package.version,
        fixture.target_triple.clone(),
    )?;
    let (installed, receipt) = installer.verified_installed_native_with_receipt(&package_ref)?;
    let executable = installer.verified_executable_path(&package_ref)?;
    let manifest = installed.manifest().clone();
    let spec = PluginActivationSpec::verified_native(installed, executable, receipt, manifest)?;
    Ok(spec)
}

fn activation_invocation(
    operation_kind: &str,
    invocation_id: &str,
    input: serde_json::Value,
    capabilities: Arc<dyn CapabilityInvoker>,
) -> Invocation {
    Invocation {
        operation_kind: operation_kind.into(),
        schema_version: 1,
        execution_id: "connector-activation-provider-execution".into(),
        invocation_id: invocation_id.into(),
        node_id: "provider-node".into(),
        idempotency_key: format!("activation:{invocation_id}"),
        input,
        metadata: BTreeMap::from([("organizationId".into(), json!("connector-activation-test"))]),
        services: ConnectorServices {
            capabilities,
            secrets: Arc::new(FixtureSecrets),
            ..ConnectorServices::default()
        },
        ..Invocation::default()
    }
}

#[tokio::test]
async fn verified_native_package_activates_factory_and_stops_on_host_shutdown()
-> Result<(), Box<dyn ErrorError>> {
    // Arrange
    let _turn = SIDECAR_TURN.lock().await;
    let fixture = signed_sidecar_fixture();
    let temporary = tempfile::tempdir()?;
    let installer = PluginInstaller::new(temporary.path().join("installed"));
    installer.install_verified_indexed_tar_zst_with_trust(
        &fixture.index,
        ASSET_NAME,
        &fixture.archive,
        &fixture.consent,
    )?;
    let package_ref = PluginVersionRef::new(PACKAGE_ID, "1.0.0", fixture.target_triple)?;
    let (installed, receipt) = installer.verified_installed_native_with_receipt(&package_ref)?;
    let executable = installer.verified_executable_path(&package_ref)?;
    let manifest = installed.manifest().clone();
    let spec = PluginActivationSpec::verified_native(installed, executable, receipt, manifest)?;

    // Act
    let activated = PluginActivation::start(
        vec![spec],
        PluginSecurityMode::EnforceSha256,
        Duration::from_secs(30),
    )
    .await?;
    let (packages, supervisor) = activated.into_parts();
    let (installed, package) = packages
        .into_iter()
        .next()
        .ok_or_else(|| IoError::other("activation did not stage the verified package"))?;
    let handler = Arc::clone(
        package
            .operators()
            .first()
            .and_then(|operator| operator.in_process.as_ref())
            .ok_or_else(|| IoError::other("activation did not stage a factory"))?,
    );
    let host = HostBuilder::new()
        .verified_plugin_connector(installed, Box::new(package))
        .build()?;
    let pin = host
        .registry()
        .as_operator_registry()
        .package_pin_for("TEST.ACTIVATION:ECHO");
    let output = handler
        .invoke(Invocation {
            operation_kind: "TEST.ACTIVATION:ECHO".into(),
            schema_version: 1,
            execution_id: "execution-1".into(),
            invocation_id: "invocation-1".into(),
            node_id: "node-1".into(),
            idempotency_key: "activation-test".into(),
            input: json!({"message":"activated"}),
            services: ConnectorServices::default(),
            ..Invocation::default()
        })
        .await?;
    let active_status = supervisor.status(PACKAGE_ID).await;
    supervisor.stop(Duration::from_secs(1)).await?;
    let stopped_status = supervisor.status(PACKAGE_ID).await;

    // Assert
    assert_eq!(output.output, json!({"message":"activated"}));
    assert!(pin.is_some());
    assert_eq!(active_status.state, PluginLifecycleStatus::Healthy);
    assert_eq!(stopped_status.state, PluginLifecycleStatus::Stopped);
    Ok(())
}

#[tokio::test]
async fn activation_failure_on_second_package_rolls_back_started_processes()
-> Result<(), Box<dyn ErrorError>> {
    // Arrange
    let _turn = SIDECAR_TURN.lock().await;
    let nonce = format!("{}-{}", ProcessId(), Utc::now().timestamp_micros());
    let first_package_id = format!("connector-activation.rollback.first.{nonce}");
    let second_package_id = format!("connector-activation.rollback.second.{nonce}");
    let temporary = tempfile::tempdir()?;
    let first = prepare_fixture(
        signed_sidecar_fixture_for(&first_package_id, operator_descriptor()),
        &temporary.path().join("first"),
    )?;
    let mut mismatched_descriptor = operator_descriptor();
    mismatched_descriptor.kind = "TEST.ACTIVATION:OTHER".into();
    let second = prepare_fixture(
        signed_sidecar_fixture_for(&second_package_id, mismatched_descriptor),
        &temporary.path().join("second"),
    )?;
    let registry = EnvTempDir();
    let has_record = |package_id: &str| -> Result<bool, IoError> {
        Ok(FsReadDir(&registry)?.filter_map(Result::ok).any(|entry| {
            entry.file_name().to_str().is_some_and(|name| {
                name.starts_with(&format!("{package_id}-")) && name.ends_with(".pid")
            })
        }))
    };
    assert!(!has_record(&first_package_id)?);
    assert!(!has_record(&second_package_id)?);

    // Act
    let result = PluginActivation::start(
        vec![first, second],
        PluginSecurityMode::EnforceSha256,
        Duration::from_secs(30),
    )
    .await;

    // Assert
    assert!(result.is_err());
    assert!(!has_record(&first_package_id)?);
    assert!(!has_record(&second_package_id)?);
    Ok(())
}

#[tokio::test]
async fn an_activated_http_package_runs_a_workflow_through_the_host_provider()
-> Result<(), Box<dyn ErrorError>> {
    // Arrange
    let _turn = SIDECAR_TURN.lock().await;
    let temporary = tempfile::tempdir()?;
    let activated = start_fixture(http_sidecar_fixture(), temporary.path()).await?;
    let http_server = FaultyHttpServer::start(vec![(
        "/artifact".into(),
        FaultBehavior::Respond {
            status: 200,
            body: b"through the host provider".to_vec(),
        },
    )])
    .await?;
    let url = http_server.url("/artifact")?;
    let policy = serde_json::from_slice::<EgressPolicy>(&fixture_egress_policy(&url)?)?;
    let provider: Arc<dyn CapabilityProvider> = Arc::new(
        HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY])?
            .into_capability_provider()?,
    );
    let runtime = RuntimeBuilder::new()
        .egress_authorizer(Arc::new(SwappableEgressAuthorizer::new(
            policy,
            SystemEgressResolver,
        )))
        .with_activated_plugins(activated, vec![provider])
        .build()
        .await?;

    // Act
    let result = run_http_request(runtime, &url).await?;
    http_server.shutdown().await?;

    // Assert
    assert_eq!(result.error, None);
    assert_eq!(
        result.output,
        Some(json!({"status": 200, "body": "through the host provider"}))
    );
    Ok(())
}

#[tokio::test]
async fn a_registered_connector_provider_serves_an_activated_http_package()
-> Result<(), Box<dyn ErrorError>> {
    // Arrange
    let _turn = SIDECAR_TURN.lock().await;
    let temporary = tempfile::tempdir()?;
    let activated = start_fixture(http_sidecar_fixture(), temporary.path()).await?;
    let http_server = FaultyHttpServer::start(vec![(
        "/artifact".into(),
        FaultBehavior::Respond {
            status: 200,
            body: b"through the registered provider".to_vec(),
        },
    )])
    .await?;
    let url = http_server.url("/artifact")?;
    let policy = serde_json::from_slice::<EgressPolicy>(&fixture_egress_policy(&url)?)?;
    let runtime = RuntimeBuilder::new()
        .egress_authorizer(Arc::new(SwappableEgressAuthorizer::new(
            policy,
            SystemEgressResolver,
        )))
        .with_activated_plugins(activated, Vec::new())
        .register_connector_provider(Arc::new(
            HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY])?
                .into_capability_provider()?,
        ))
        .build()
        .await?;

    // Act
    let result = run_http_request(runtime, &url).await?;
    http_server.shutdown().await?;

    // Assert
    assert_eq!(result.error, None);
    assert_eq!(
        result.output,
        Some(json!({"status": 200, "body": "through the registered provider"}))
    );
    Ok(())
}

#[tokio::test]
async fn an_activated_http_package_serves_its_own_requests() -> Result<(), Box<dyn ErrorError>> {
    // Arrange
    let _turn = SIDECAR_TURN.lock().await;
    let temporary = tempfile::tempdir()?;
    let activated = start_fixture(http_sidecar_fixture(), temporary.path()).await?;
    let http_server = FaultyHttpServer::start(vec![(
        "/artifact".into(),
        FaultBehavior::Respond {
            status: 200,
            body: b"through the connector itself".to_vec(),
        },
    )])
    .await?;
    let url = http_server.url("/artifact")?;
    let policy = serde_json::from_slice::<EgressPolicy>(&fixture_egress_policy(&url)?)?;
    let runtime = RuntimeBuilder::new()
        .egress_authorizer(Arc::new(SwappableEgressAuthorizer::new(
            policy,
            SystemEgressResolver,
        )))
        .with_activated_plugins(activated, Vec::new())
        .build()
        .await?;

    // Act
    let result = run_http_request(runtime, &url).await?;
    http_server.shutdown().await?;

    // Assert
    assert_eq!(result.error, None);
    assert_eq!(
        result.output,
        Some(json!({"status": 200, "body": "through the connector itself"}))
    );
    Ok(())
}

#[tokio::test]
async fn an_activated_http_package_obeys_the_egress_policy_of_the_host()
-> Result<(), Box<dyn ErrorError>> {
    // Arrange
    let _turn = SIDECAR_TURN.lock().await;
    let temporary = tempfile::tempdir()?;
    let activated = start_fixture(http_sidecar_fixture(), temporary.path()).await?;
    let http_server = FaultyHttpServer::start(vec![(
        "/artifact".into(),
        FaultBehavior::Respond {
            status: 200,
            body: b"must not be reached".to_vec(),
        },
    )])
    .await?;
    let url = http_server.url("/artifact")?;
    let policy = serde_json::from_slice::<EgressPolicy>(&fixture_egress_policy(
        "http://127.0.0.1:9/artifact",
    )?)?;
    let runtime = RuntimeBuilder::new()
        .egress_authorizer(Arc::new(SwappableEgressAuthorizer::new(
            policy,
            SystemEgressResolver,
        )))
        .with_activated_plugins(activated, Vec::new())
        .build()
        .await?;

    // Act
    let result = run_http_request(runtime, &url).await?;
    http_server.shutdown().await?;

    // Assert
    assert_eq!(result.output, None);
    let error = result
        .error
        .ok_or_else(|| IoError::other("the request must fail"))?;
    assert_eq!(error.code.as_str(), "POLICY_REJECTED", "{error:?}");
    Ok(())
}

async fn run_http_request(
    runtime: FlektorRuntime,
    url: &str,
) -> Result<ExecutionResult, Box<dyn ErrorError>> {
    let token = "a".repeat(64);
    let host = HostServer::new(runtime, token.clone())?
        .with_scope_credentials(vec![ScopedControlCredential::static_token(
            token.clone(),
            vec![ScopeGrant {
                organization: "local".into(),
                project: None,
                environment: None,
                role: AdminRole::WorkflowUser,
            }],
        )?])?
        .start()
        .await?;
    let app = Flektor::connect(host.connection(Scope::new("local", "billing", "test"))).await?;
    let registration = app
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "activated-http", "entry": ["request"]},
            "nodes": [
                {"id": "request", "operation": "FLEKTOR.HTTP:REQUEST", "input": {
                    "url": url, "method": "GET", "response": {"mode": "envelope"}
                }},
                {"id": "end", "operation": "core.end", "input": {
                    "status": "@node.request.output.statusCode",
                    "body": "@node.request.output.body"
                }}
            ],
            "edges": [{"from": "request", "to": "end"}]
        }))
        .await?;
    let result = app.run(&registration, json!({})).await?;
    app.close().await?;
    host.stop().await?;
    Ok(result)
}

#[tokio::test]
async fn an_activated_s3_package_without_a_provider_names_the_package_and_capability()
-> Result<(), Box<dyn ErrorError>> {
    // Arrange
    let _turn = SIDECAR_TURN.lock().await;
    let temporary = tempfile::tempdir()?;
    let activated = start_fixture(s3_sidecar_fixture(), temporary.path()).await?;

    // Act
    let error = RuntimeBuilder::new()
        .with_activated_plugins(activated, Vec::new())
        .build()
        .await
        .err()
        .ok_or_else(|| IoError::other("S3 has no provider"))?;

    // Assert
    let message = error.to_string();
    assert!(message.contains("flektor-s3"), "{message}");
    assert!(message.contains(S3_TRANSFER_CAPABILITY), "{message}");
    Ok(())
}

fn s3_sidecar_fixture() -> SignedSidecarFixture {
    signed_provider_fixture(
        &s3_package(),
        PathBuf::from(env!("CARGO_BIN_EXE_connector_s3_sidecar")),
        "flektor-s3.tar.zst",
        &["access-key", "secret-key"],
    )
}

fn http_sidecar_fixture() -> SignedSidecarFixture {
    signed_provider_fixture(
        &http_package(),
        PathBuf::from(env!("CARGO_BIN_EXE_connector_http_sidecar")),
        "flektor-http.tar.zst",
        &[],
    )
}

#[tokio::test]
async fn first_party_http_and_s3_run_from_verified_sidecar_artifacts()
-> Result<(), Box<dyn ErrorError>> {
    // Arrange
    let _turn = SIDECAR_TURN.lock().await;
    let temporary = tempfile::tempdir()?;
    let http_fixture = http_sidecar_fixture();
    let s3_fixture = s3_sidecar_fixture();
    let (http_package, http_supervisor) =
        activate_fixture(http_fixture, &temporary.path().join("http")).await?;
    let (s3_package, s3_supervisor) =
        activate_fixture(s3_fixture, &temporary.path().join("s3")).await?;
    let http_server = FaultyHttpServer::start(vec![(
        "/artifact".into(),
        FaultBehavior::Respond {
            status: 200,
            body: b"http from signed artifact".to_vec(),
        },
    )])
    .await?;
    let s3_server =
        FixtureS3Server::start(S3FixtureCredentials::new(S3_ACCESS_KEY, S3_SECRET_KEY)?).await?;
    let http_handler = http_package
        .operators()
        .iter()
        .find(|operator| operator.descriptor.kind == "FLEKTOR.HTTP:REQUEST")
        .and_then(|operator| operator.in_process.as_ref())
        .ok_or_else(|| IoError::other("HTTP sidecar factory is missing"))?;
    let s3_put_handler = s3_package
        .operators()
        .iter()
        .find(|operator| operator.descriptor.kind == "FLEKTOR.S3:PUT")
        .and_then(|operator| operator.in_process.as_ref())
        .ok_or_else(|| IoError::other("S3 PUT sidecar factory is missing"))?;
    let s3_get_handler = s3_package
        .operators()
        .iter()
        .find(|operator| operator.descriptor.kind == "FLEKTOR.S3:GET")
        .and_then(|operator| operator.in_process.as_ref())
        .ok_or_else(|| IoError::other("S3 GET sidecar factory is missing"))?;
    let http_capability = Arc::new(RecordingCapabilityInvoker::new(Arc::new(
        HttpProvider::new([HTTP_REQUEST_CAPABILITY])?,
    )));
    let s3_capability = Arc::new(RecordingCapabilityInvoker::new(Arc::new(
        AwsS3Provider::new([S3_TRANSFER_CAPABILITY])?.with_secrets(Arc::new(FixtureSecrets)),
    )));
    let http_url = http_server.url("/artifact")?;
    let s3_endpoint = s3_server.endpoint();
    let http_egress_policy = fixture_egress_policy(&http_url)?;
    let s3_egress_policy = fixture_egress_policy(&s3_endpoint)?;
    let mut put_input = serde_json::json!({
        "bucket": "bucket",
        "key": "object.txt",
        "endpoint": s3_endpoint,
        "accessKeyId": "@secret.access-key",
        "secretAccessKey": "@secret.secret-key",
        "maxBytes": 1024,
        "timeoutMs": 1000,
        "body": "committed before response loss"
    });

    // Act
    let mut http_invocation = activation_invocation(
        "FLEKTOR.HTTP:REQUEST",
        "http-request",
        serde_json::json!({
            "url": http_url,
            "method": "GET",
            "timeoutMs": 1000,
            "response": {"maxBytes": 1024, "artifactThresholdBytes": 512}
        }),
        Arc::clone(&http_capability) as Arc<dyn CapabilityInvoker>,
    );
    http_invocation.egress_policy_json = http_egress_policy;
    let http_output = http_handler
        .invoke(http_invocation)
        .await
        .map_err(|error| {
            IoError::other(format!(
                "HTTP sidecar invocation failed: {}; {}",
                error.code,
                http_capability.evidence()
            ))
        })?;
    s3_server.lose_next_put_response();
    let mut put_invocation = activation_invocation(
        "FLEKTOR.S3:PUT",
        "s3-put-lost-response",
        put_input.clone(),
        Arc::clone(&s3_capability) as Arc<dyn CapabilityInvoker>,
    );
    put_invocation.egress_policy_json = s3_egress_policy.clone();
    put_invocation.secret_handles = vec!["access-key".into(), "secret-key".into()];
    let lost_put_response = s3_put_handler
        .invoke(put_invocation)
        .await
        .expect_err("the fixture drops the committed PUT response");
    put_input
        .as_object_mut()
        .expect("object input")
        .remove("body");
    let mut get_invocation = activation_invocation(
        "FLEKTOR.S3:GET",
        "s3-get-after-lost-put-response",
        put_input,
        Arc::clone(&s3_capability) as Arc<dyn CapabilityInvoker>,
    );
    get_invocation.egress_policy_json = s3_egress_policy;
    get_invocation.secret_handles = vec!["access-key".into(), "secret-key".into()];
    let s3_output = s3_get_handler
        .invoke(get_invocation)
        .await
        .map_err(|error| {
            IoError::other(format!(
                "S3 GET sidecar invocation failed: {}; {}",
                error.code,
                s3_capability.evidence()
            ))
        })?;
    http_server.wait_for_requests(1).await;
    s3_server.wait_for_requests(2).await;
    let s3_objects = s3_server.objects();
    http_supervisor.stop(Duration::from_secs(1)).await?;
    s3_supervisor.stop(Duration::from_secs(1)).await?;
    http_server.shutdown().await?;
    s3_server.shutdown().await?;

    // Assert
    assert_eq!(http_output.output["statusCode"], 200);
    assert_eq!(http_output.output["body"], "http from signed artifact");
    assert!(!lost_put_response.code.is_empty());
    assert_eq!(s3_output.output["body"], "committed before response loss");
    assert_eq!(s3_output.output["bytes"], 30);
    assert_eq!(
        s3_objects.get("/bucket/object.txt"),
        Some(&b"committed before response loss".to_vec())
    );
    Ok(())
}
