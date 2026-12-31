use super::{package_major, validate_package_metadata};
use crate::plugin_manager::manager::TrustLedger;
use crate::plugin_manager::manager::manifest::validate_relative_path;
use crate::plugin_manager::manager::{
    ComponentEnvironmentRequirements, ComponentOperatingSystem, ConsentDisclosure,
    ConsentDisposition, ConsentPlatform, ExternalServiceRequirement, InstallRequest,
    NativePluginPackageInput, OperatorDescriptor, PackageSelector, PluginAdapterServiceDescriptor,
    PluginArtifact, PluginArtifactLane, PluginArtifactMode, PluginConsent, PluginConsentKey,
    PluginDependency, PluginError, PluginIndex, PluginIndexEntry, PluginInstallAdmission,
    PluginInstallPlatformTier, PluginInstaller, PluginPackageManifest, PluginPackageMetadata,
    PluginPackageType, PluginPermissions, PluginPin, PluginProvenance, PluginRegistryService,
    PluginState, PluginTransitionLedger, PluginTransitionState, PluginTrustStore, PluginVersionRef,
    RegistryMode, RootStatus, TrustRoot, Utc, VerifiedPluginIndex, WasmPluginPackageInput,
};
use crate::plugin_manager::state::{
    PackagePinIdentity, PinUsageError, PinUsageQuery, PluginPins, PluginSignature,
};
use crate::plugins::api::DescriptorDigest;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use flektor_plugin_sdk::ComponentExecutionPolicy;
use ring::rand::SystemRandom as RandSystemRandom;
use ring::signature::Ed25519KeyPair as SignatureEd25519KeyPair;
use ring::signature::KeyPair;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::env::current_exe as EnvCurrentExe;
use std::env::temp_dir as EnvTempDir;
use std::fs;
use std::io::empty as IoEmpty;
use std::io::{Cursor, Error as IoError};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf as PathPathBuf;
use std::process::id as ProcessId;
use std::sync::Barrier;
use std::thread::scope;
use zstd::stream::encode_all as StreamEncodeAll;

fn test_provenance() -> PluginProvenance {
    PluginProvenance::new(
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "https://github.com/flektor-io/flektor",
        "flektor-plugin-publication/1",
    )
    .expect("test provenance")
}

fn test_package_metadata() -> PluginPackageMetadata {
    PluginPackageMetadata {
        package_type: PluginPackageType::Connector,
        license: "MIT".into(),
        provenance: test_provenance(),
        contract_compatibility: "^1.0.0".into(),
        abi_compatibility: "^1.0.0".into(),
        dependencies: Vec::<PluginDependency>::new(),
        adapter_descriptor: None,
    }
}

#[test]
fn adapter_service_descriptor_accepts_a_bounded_atomic_contract() {
    // Arrange
    let descriptor = PluginAdapterServiceDescriptor {
        ports: vec!["executionStore".into(), "stateStore".into()],
        authorities: vec!["ExecutionAuthority".into()],
        atomic_groups: vec![vec!["executionStore".into(), "stateStore".into()]],
        contract_version: 1,
        schema_version: 1,
        capabilities: vec!["executionStore.atomic_commit.v1".into()],
        limits: BTreeMap::from([("maxBatchItems".into(), 100)]),
        dependencies: vec!["flektor-postgres-catalog".into()],
    };

    // Act
    let result = descriptor.validate("flektor-postgres-adapter");

    // Assert
    assert!(result.is_ok());
}

#[test]
fn adapter_service_descriptor_rejects_atomic_groups_outside_its_ports() {
    // Arrange
    let descriptor = PluginAdapterServiceDescriptor {
        ports: vec!["executionStore".into(), "stateStore".into()],
        authorities: vec!["ExecutionAuthority".into()],
        atomic_groups: vec![vec!["executionStore".into(), "jobQueue".into()]],
        contract_version: 1,
        schema_version: 1,
        capabilities: Vec::new(),
        limits: BTreeMap::new(),
        dependencies: Vec::new(),
    };

    // Act
    let result = descriptor.validate("flektor-postgres-adapter");

    // Assert
    assert!(result.is_err());
}

#[test]
fn adapter_package_metadata_requires_a_signed_service_descriptor() {
    // Arrange
    let mut metadata = test_package_metadata();
    metadata.package_type = PluginPackageType::Adapter;

    // Act
    let result = validate_package_metadata(&metadata);

    // Assert
    assert!(result.is_err());
}

fn test_permissions_hash() -> String {
    PluginPermissions::default()
        .normalized_hash()
        .expect("default permission hash")
}

fn test_artifact_defaults(digest: &str) -> PluginArtifact {
    PluginArtifact {
        lane: PluginArtifactLane::Native,
        profile: ComponentExecutionPolicy::TrustedNative,
        mode: PluginArtifactMode::Sidecar,
        target_triple: Some("x86_64-unknown-linux-gnu".into()),
        executable_path: "bin/operator".into(),
        executable_sha256: digest.into(),
        asset_name: "demo.tar.zst".into(),
        download_url: "https://example.invalid/demo.tar.zst".into(),
        mirror_urls: Vec::new(),
        sha256: digest.into(),
        compressed_size: 1,
        unpacked_size: 1,
        capabilities: Vec::new(),
        permissions: PluginPermissions::default(),
        operator_descriptors_digest: digest.into(),
    }
}

fn test_wasm_artifact_defaults(digest: &str) -> PluginArtifact {
    PluginArtifact {
        lane: PluginArtifactLane::Wasm,
        profile: ComponentExecutionPolicy::Isolated,
        mode: PluginArtifactMode::WasmComponent,
        target_triple: None,
        ..test_artifact_defaults(digest)
    }
}

struct IndexSigner {
    id: String,
    key_pair: SignatureEd25519KeyPair,
}

impl IndexSigner {
    fn generate(id: &str) -> Self {
        let key_pkcs8 = SignatureEd25519KeyPair::generate_pkcs8(&RandSystemRandom::new())
            .expect("test signing key");
        let key_pair =
            SignatureEd25519KeyPair::from_pkcs8(key_pkcs8.as_ref()).expect("test signing key pair");
        Self {
            id: id.into(),
            key_pair,
        }
    }

    fn sign(&self, index: &PluginIndex) -> (Vec<u8>, Vec<u8>) {
        let bytes = serde_json::to_vec(index).expect("serialized test index");
        let signature = self.key_pair.sign(&bytes);
        (bytes, signature.as_ref().to_vec())
    }

    fn trust_root(&self) -> TrustRoot {
        TrustRoot {
            id: self.id.clone(),
            public_key: self.key_pair.public_key().as_ref().to_vec(),
            status: RootStatus::Active,
            not_after: None,
        }
    }
}

#[test]
fn plan_install_rejects_untrusted_native_package_with_the_stable_code() {
    // Arrange
    let admission = PluginInstallAdmission::new(PluginInstallPlatformTier::TrustedOnly);

    // Act
    let result = admission.plan_install(PluginArtifactLane::Native, false);

    // Assert
    let error = result.expect_err("untrusted native package must be rejected");
    assert_eq!(error.code(), Some("PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED"));
    assert_eq!(error.classification(), Some("unavailable"));
    assert!(error.is_terminal());
}

#[test]
fn plan_install_keeps_verified_native_and_wasm_packages_available_on_trusted_only_platforms() {
    // Arrange
    let admission = PluginInstallAdmission::new(PluginInstallPlatformTier::TrustedOnly);

    // Act
    let verified_native = admission.plan_install(PluginArtifactLane::Native, true);
    let wasm = admission.plan_install(PluginArtifactLane::Wasm, false);

    // Assert
    assert!(verified_native.is_ok());
    assert!(wasm.is_ok());
}

fn manifest(package_id: &str, files: &BTreeMap<String, Vec<u8>>) -> PluginPackageManifest {
    PluginPackageManifest {
        schema: "flektor.plugin-package/v1".into(),
        package_id: package_id.into(),
        version: "1.0.0".into(),
        target_triple: "x86_64-unknown-linux-gnu".into(),
        lane: PluginArtifactLane::Native,
        execution_profile: ComponentExecutionPolicy::TrustedNative,
        executable: "bin/operator".into(),
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1".into(),
        permissions: PluginPermissions::default(),
        capabilities: Default::default(),
        operators: Vec::new(),
        files: files
            .iter()
            .map(|(path, bytes)| {
                (
                    path.clone(),
                    format!("sha256:{}", hex::encode(Sha256::digest(bytes))),
                )
            })
            .collect(),
        provenance: test_provenance(),
        environment_requirements: ComponentEnvironmentRequirements::for_native_target(
            "x86_64-unknown-linux-gnu",
        ),
    }
}

#[test]
fn component_environment_requirements_serialize_services_and_supported_systems() {
    // Arrange
    let requirements = ComponentEnvironmentRequirements {
        services: vec![ExternalServiceRequirement {
            name: "redis".into(),
            minimum_version: Some("7.4".into()),
        }],
        supported_operating_systems: BTreeSet::from([
            ComponentOperatingSystem::Linux,
            ComponentOperatingSystem::Macos,
        ]),
    };

    // Act
    let serialized = serde_json::to_value(&requirements).expect("serialize requirements");

    // Assert
    assert_eq!(serialized["services"][0]["name"], "redis");
    assert_eq!(serialized["services"][0]["minimumVersion"], "7.4");
    assert_eq!(serialized["supportedOperatingSystems"][0], "linux");
    assert_eq!(serialized["supportedOperatingSystems"][1], "macos");
}

#[test]
fn component_environment_requirements_reject_duplicate_service_names() {
    // Arrange
    let requirements = ComponentEnvironmentRequirements {
        services: vec![
            ExternalServiceRequirement {
                name: "redis".into(),
                minimum_version: Some("7.4".into()),
            },
            ExternalServiceRequirement {
                name: "redis".into(),
                minimum_version: None,
            },
        ],
        supported_operating_systems: BTreeSet::from([ComponentOperatingSystem::Linux]),
    };

    // Act
    let result = requirements.validate();

    // Assert
    assert!(matches!(result, Err(PluginError::Invalid(_))));
}

#[test]
fn component_environment_requirements_require_minimum_service_versions() {
    // Arrange
    let requirements = ComponentEnvironmentRequirements {
        services: vec![ExternalServiceRequirement {
            name: "redis".into(),
            minimum_version: None,
        }],
        supported_operating_systems: BTreeSet::from([ComponentOperatingSystem::Linux]),
    };

    // Act
    let result = requirements.validate();

    // Assert
    assert!(matches!(result, Err(PluginError::Invalid(_))));
}

#[test]
fn old_package_manifests_without_environment_requirements_remain_readable() {
    // Arrange
    let mut serialized = serde_json::to_value(manifest("demo", &BTreeMap::new()))
        .expect("serialize package manifest");
    serialized
        .as_object_mut()
        .expect("manifest object")
        .remove("environmentRequirements");

    // Act
    let decoded: PluginPackageManifest =
        serde_json::from_value(serialized).expect("decode legacy package manifest");

    // Assert
    assert!(
        decoded
            .environment_requirements
            .supports(ComponentOperatingSystem::Linux)
    );
    assert!(
        decoded
            .environment_requirements
            .supports(ComponentOperatingSystem::Macos)
    );
    assert!(
        decoded
            .environment_requirements
            .supports(ComponentOperatingSystem::Windows)
    );
}

#[test]
fn native_manifest_rejects_environment_requirements_excluding_its_target() {
    // Arrange
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let mut package = manifest("demo", &files);
    package.environment_requirements.supported_operating_systems =
        BTreeSet::from([ComponentOperatingSystem::Windows]);

    // Act
    let result = package.validate();

    // Assert
    assert!(matches!(result, Err(PluginError::Invalid(_))));
}

#[test]
fn package_descriptors_use_typed_ports_without_changing_wire_names_or_digest() {
    // Arrange
    let descriptor = OperatorDescriptor {
        kind: "ACME.TEST:RUN".into(),
        schema_version: 1,
        label: "Run".into(),
        description: "Run".into(),
        category: "test".into(),
        icon: "test".into(),
        config_schema: serde_json::json!({})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output_schema: serde_json::json!({})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: serde_json::json!({})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: Vec::new(),
        required_ports: vec!["artifact".into(), "vendor.telemetry".into()],
        required_assets: Vec::new(),
        ..Default::default()
    };

    // Act
    let first = serde_json::to_vec(&vec![descriptor.clone()]).expect("descriptor JSON");
    let second = serde_json::to_vec(&vec![descriptor]).expect("descriptor JSON");

    // Assert
    assert_eq!(first, second);
    assert!(
        String::from_utf8(first)
            .expect("UTF-8 descriptor JSON")
            .contains("\"requiredPorts\":[\"artifact\",\"vendor.telemetry\"]")
    );
}

#[test]
fn package_descriptors_reject_empty_typed_ports() {
    // Arrange
    let descriptor = OperatorDescriptor {
        kind: "ACME.TEST:RUN".into(),
        schema_version: 1,
        label: "Run".into(),
        description: "Run".into(),
        category: "test".into(),
        icon: "test".into(),
        config_schema: serde_json::json!({})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output_schema: serde_json::json!({})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: serde_json::json!({})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: Vec::new(),
        required_ports: vec![" ".into()],
        required_assets: Vec::new(),
        ..Default::default()
    };

    // Act
    let mut manifest = manifest(
        "acme-test",
        &BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]),
    );
    manifest.operators = vec![descriptor];

    let result = manifest.validate();

    // Assert
    let Err(PluginError::Invalid(reason)) = result else {
        panic!("invalid required ports use the invalid package variant");
    };
    assert!(reason.contains("required ports"));
}

fn package_archive(manifest: &PluginPackageManifest, files: &BTreeMap<String, Vec<u8>>) -> Vec<u8> {
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        let manifest = serde_json::to_vec(manifest).expect("manifest JSON");
        append_tar_file(&mut builder, "manifest.json", &manifest);
        for (path, bytes) in files {
            append_tar_file(&mut builder, path, bytes);
        }
        builder.finish().expect("finish tar");
    }
    StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package")
}

#[test]
fn package_archive_entry_limit_counts_directories() {
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        for index in 0..65 {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Directory);
            header.set_size(0);
            header.set_mode(0o755);
            header.set_cksum();
            builder
                .append_data(&mut header, format!("directory-{index}"), &[][..])
                .expect("append directory");
        }
        builder.finish().expect("finish tar");
    }
    let archive = StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package");

    let result = PluginInstaller::for_fuzzing().unpack_for_fuzzing(&archive);

    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("archive entries")
    ));
}

#[test]
fn package_archive_entry_limit_counts_hidden_gnu_metadata_entries() {
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        for index in 0..65 {
            append_tar_entry(
                &mut builder,
                tar::EntryType::GNULongName,
                &format!("././@LongLink{index}"),
                b"name\0",
            );
        }
        builder.finish().expect("finish tar");
    }
    let archive = StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package");

    let result = PluginInstaller::for_fuzzing().unpack_for_fuzzing(&archive);

    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("archive entries")
    ));
}

#[test]
fn package_archive_rejects_oversized_metadata_before_tar_materialization() {
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        let oversized_metadata = vec![b'x'; 16 * 1024 + 1];
        append_tar_entry(
            &mut builder,
            tar::EntryType::XHeader,
            "PaxHeaders/metadata",
            &oversized_metadata,
        );
        builder.finish().expect("finish tar");
    }
    let archive = StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package");

    let result = PluginInstaller::for_fuzzing().unpack_for_fuzzing(&archive);

    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("metadata entry")
    ));
}

#[test]
fn package_archive_bounds_total_metadata_across_raw_entries() {
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        let metadata = vec![b'x'; 16 * 1024];
        for index in 0..65 {
            append_tar_entry(
                &mut builder,
                tar::EntryType::XHeader,
                &format!("PaxHeaders/metadata-{index}"),
                &metadata,
            );
        }
        builder.finish().expect("finish tar");
    }
    let archive = StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package");

    let result = PluginInstaller::new(PathPathBuf::new()).unpack_for_fuzzing(&archive);

    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("archive metadata exceeds")
    ));
}

#[test]
fn package_archive_accepts_the_raw_entry_limit() {
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package_manifest = manifest("demo", &files);
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        for index in 0..62 {
            append_tar_entry(
                &mut builder,
                tar::EntryType::dir(),
                &format!("directory-{index}"),
                &[],
            );
        }
        let manifest_bytes = serde_json::to_vec(&package_manifest).expect("manifest JSON");
        append_tar_file(&mut builder, "manifest.json", &manifest_bytes);
        append_tar_file(&mut builder, "bin/operator", b"operator");
        builder.finish().expect("finish tar");
    }
    let archive = StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package");

    let result = PluginInstaller::for_fuzzing().unpack_for_fuzzing(&archive);

    assert!(result.is_ok(), "exactly 64 raw tar entries are accepted");
}

#[test]
fn package_archive_rejects_nonzero_trailing_data() {
    let mut tar_bytes = Vec::new();
    {
        let builder = tar::Builder::new(&mut tar_bytes);
        builder.into_inner().expect("finish empty tar");
    }
    tar_bytes.extend_from_slice(b"not tar padding");
    let archive = StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package");

    let result = PluginInstaller::for_fuzzing().unpack_for_fuzzing(&archive);

    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("after the tar archive")
    ));
}

#[test]
fn package_archive_bounds_trailing_decompression_expansion() {
    let mut tar_bytes = Vec::new();
    {
        let builder = tar::Builder::new(&mut tar_bytes);
        builder.into_inner().expect("finish empty tar");
    }
    tar_bytes.resize(tar_bytes.len() + 10 * 1024 * 1024, 0);
    let archive = StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package");
    assert!(archive.len() as u64 <= PluginInstaller::FUZZ_MAX_COMPRESSED_BYTES);

    let result = PluginInstaller::for_fuzzing().unpack_for_fuzzing(&archive);

    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("decompressed size limit")
    ));
}

#[test]
fn package_archive_rejects_duplicate_paths_before_installation() {
    let root = tempfile::tempdir().expect("plugin root");
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let mut tar_bytes = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_bytes);
        let manifest_bytes = serde_json::to_vec(&package).expect("manifest JSON");
        append_tar_file(&mut builder, "manifest.json", &manifest_bytes);
        append_tar_file(&mut builder, "bin/operator", b"operator");
        append_tar_file(&mut builder, "bin/operator", b"operator");
        builder.finish().expect("finish tar");
    }
    let archive = StreamEncodeAll(Cursor::new(tar_bytes), 0).expect("compress package");

    let result = PluginInstaller::new(root.path()).install_tar_zst(&archive);

    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("duplicate path")
    ));
    assert!(!root.path().join("demo").exists());
}

#[test]
fn package_archive_rejects_a_truncated_zstd_stream_before_installation() {
    let root = tempfile::tempdir().expect("plugin root");
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let mut archive = package_archive(&package, &files);
    archive.pop();

    let result = PluginInstaller::new(root.path()).install_tar_zst(&archive);

    assert!(matches!(result, Err(PluginError::Invalid(_))));
    assert!(!root.path().join("demo").exists());
}

#[test]
fn package_install_failure_removes_partial_staging_files() {
    let root = tempfile::tempdir().expect("plugin root");
    let files = BTreeMap::from([
        ("bin/operator".into(), b"operator".to_vec()),
        ("collision".into(), b"file".to_vec()),
        ("collision/child".into(), b"child".to_vec()),
    ]);
    let package = manifest("demo", &files);
    let archive = package_archive(&package, &files);

    let result = PluginInstaller::new(root.path()).install_tar_zst(&archive);

    assert!(matches!(result, Err(PluginError::Io(_))));
    let staging_parent = root.path().join("demo/1.0.0");
    let entries = fs::read_dir(&staging_parent)
        .expect("version parent remains after a staging error")
        .map(|entry| entry.expect("package entry").file_name())
        .collect::<Vec<_>>();
    assert!(
        entries.is_empty(),
        "staging artifacts remained: {entries:?}"
    );
}

fn append_tar_file(builder: &mut tar::Builder<&mut Vec<u8>>, path: &str, bytes: &[u8]) {
    append_tar_entry(builder, tar::EntryType::file(), path, bytes);
}

fn append_tar_entry(
    builder: &mut tar::Builder<&mut Vec<u8>>,
    entry_type: tar::EntryType,
    path: &str,
    bytes: &[u8],
) {
    let mut header = tar::Header::new_gnu();
    header.set_size(bytes.len() as u64);
    header.set_mode(0o644);
    header.set_entry_type(entry_type);
    header.set_cksum();
    builder
        .append_data(&mut header, path, bytes)
        .expect("append tar file");
}

#[test]
fn package_identity_cannot_escape_the_plugin_root() {
    // Arrange
    let files = BTreeMap::from([("bin/operator".into(), b"old".to_vec())]);
    let outside = manifest("../outside", &files);
    let windows_outside = manifest("..\\outside", &files);

    // Act
    let outside_result = outside.validate();
    let windows_result = windows_outside.validate();

    // Assert
    assert!(matches!(
        outside_result,
        Err(PluginError::Invalid(message)) if message.contains("package_id")
    ));
    assert!(matches!(
        windows_result,
        Err(PluginError::Invalid(message)) if message.contains("package_id")
    ));
}

#[test]
fn manifest_rejects_non_canonical_file_paths() {
    // Arrange
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let mut package = manifest("demo", &files);
    package.executable = "bin/./operator".into();

    // Act
    let result = package.validate();

    // Assert
    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("unsafe package path")
    ));
}

#[test]
fn permission_hash_is_stable_for_equivalent_declarations() {
    // Arrange
    let first = PluginPermissions {
        network: vec![
            "https://api.example.test".into(),
            "https://auth.example.test".into(),
        ],
        environment: vec!["TOKEN".into(), "REGION".into(), "TOKEN".into()],
        subprocess: true,
        ..PluginPermissions::default()
    };
    let second = PluginPermissions {
        network: vec![
            "https://auth.example.test".into(),
            "https://api.example.test".into(),
        ],
        environment: vec!["REGION".into(), "TOKEN".into()],
        subprocess: true,
        ..PluginPermissions::default()
    };

    // Act
    let first_hash = first.normalized_hash().unwrap();
    let second_hash = second.normalized_hash().unwrap();
    let invalid = PluginPermissions {
        environment: vec!["*".into()],
        ..PluginPermissions::default()
    }
    .normalized();

    // Assert
    assert_eq!(first_hash, second_hash);
    assert!(matches!(
        invalid,
        Err(PluginError::Invalid(message)) if message.contains("allowlist")
    ));
}

#[test]
fn consent_key_reuses_minor_updates_but_not_major_updates() {
    // Arrange
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let mut patch = manifest("demo", &files);
    patch.version = "1.4.2".into();
    let mut minor = patch.clone();
    minor.version = "1.5.0".into();
    let mut major = patch.clone();
    major.version = "2.0.0".into();

    // Act
    let patch_key = PluginConsentKey::for_manifest(&patch).unwrap();
    let minor_key = PluginConsentKey::for_manifest(&minor).unwrap();
    let major_key = PluginConsentKey::for_manifest(&major).unwrap();

    // Assert
    assert_eq!(patch_key, minor_key);
    assert_ne!(patch_key, major_key);
}

#[test]
fn installation_plan_resolves_the_latest_compatible_target_and_consent() {
    // Arrange
    let digest = format!("sha256:{}", "a".repeat(64));
    let artifact = |target_triple: &str| PluginArtifact {
        lane: PluginArtifactLane::Native,
        profile: ComponentExecutionPolicy::TrustedNative,
        mode: PluginArtifactMode::Sidecar,
        target_triple: Some(target_triple.into()),
        executable_path: "bin/operator".into(),
        executable_sha256: digest.clone(),
        asset_name: format!("official-http-{target_triple}.tar.zst"),
        download_url: format!("https://example.invalid/{target_triple}.tar.zst"),
        mirror_urls: Vec::new(),
        sha256: digest.clone(),
        compressed_size: 1,
        unpacked_size: 1,
        capabilities: Vec::new(),
        permissions: PluginPermissions::default(),
        operator_descriptors_digest: digest.clone(),
    };
    let entry = |version: &str| PluginIndexEntry {
        namespace: "test.namespace".into(),
        package_id: "official.http".into(),
        version: version.into(),
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1".into(),
        metadata: test_package_metadata(),
        artifacts: vec![artifact("x86_64-pc-windows-msvc")],
        permissions_hash: test_permissions_hash(),
        operator_descriptors_digest: digest.clone(),
        operator_kinds: Vec::new(),
    };
    let index = PluginIndex {
        registry: "first-party".into(),
        schema: "flektor.plugin-index/v1".into(),
        sequence: 4,
        generated_at: Utc::now(),
        expires_at: Utc::now() + chrono::Duration::hours(1),
        release: "v1.0.0".into(),
        source_revision: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        revoked_roots: Vec::new(),
        next_roots: Vec::new(),
        packages: vec![entry("1.0.0"), entry("1.1.0")],
    };
    let mut registry = PluginRegistryService::from_verified_index(
        VerifiedPluginIndex::from_test_index(index),
        "x86_64-pc-windows-msvc",
        "1.0.0",
        "1.0.0",
    )
    .expect("valid verified index");
    let request = InstallRequest {
        package: PackageSelector::parse("official.http").unwrap(),
        mode: RegistryMode::Offline,
        accepted_permissions_hash: None,
    };

    // Act
    let plan = registry.plan_install(request.clone()).expect("plan");
    let selected_version = plan.package.version.clone();
    let selected_mode = plan.mode;
    let selected_consent = plan.consent.clone();
    let selected_disclosure = plan.consent_disclosure;
    let confirmation_error = registry
        .plan_install(request.clone())
        .expect("confirmation plan")
        .confirm();
    let mut hash_only_request = request.clone();
    hash_only_request.accepted_permissions_hash = Some(test_permissions_hash());
    let hash_only_plan = registry
        .plan_install(hash_only_request)
        .expect("hash consent plan");
    let hash_only_consent = hash_only_plan.consent.clone();
    let hash_only_confirmation = hash_only_plan.confirm();
    let confirmed = plan.confirm_interactively();
    let persisted = confirmed
        .consent_to_persist()
        .cloned()
        .expect("new consent must be persisted by the host");
    let persisted_disclosure = persisted.disclosure;
    registry.replace_consents([persisted]);
    let reused = registry.plan_install(request).expect("reused consent plan");

    let reused_confirmed = reused
        .clone()
        .confirm()
        .expect("reused consent is accepted");

    // Assert
    assert_eq!(selected_version, "1.1.0");
    assert_eq!(selected_mode, RegistryMode::Offline);
    assert_eq!(
        selected_consent,
        ConsentDisposition::RequiresInteractiveConfirmation
    );
    assert_eq!(
        selected_disclosure,
        Some(ConsentDisclosure::NoResourceAndFilesystemIsolation {
            platform: ConsentPlatform::Windows
        })
    );
    assert_eq!(persisted_disclosure, selected_disclosure);
    assert_eq!(
        hash_only_consent,
        ConsentDisposition::RequiresInteractiveConfirmation
    );
    assert!(matches!(
        hash_only_confirmation,
        Err(PluginError::ConsentRequired { .. })
    ));
    assert!(matches!(
        confirmation_error,
        Err(PluginError::ConsentRequired { .. })
    ));
    assert_eq!(reused.consent, ConsentDisposition::Reused);
    assert!(reused_confirmed.consent_to_persist().is_none());
}

#[test]
fn installation_plan_rejects_safe_mode_and_mismatched_noninteractive_hash() {
    // Arrange
    let digest = format!("sha256:{}", "b".repeat(64));
    let index = PluginIndex {
        registry: "first-party".into(),
        schema: "flektor.plugin-index/v1".into(),
        sequence: 4,
        generated_at: Utc::now(),
        expires_at: Utc::now() + chrono::Duration::hours(1),
        release: "v1.0.0".into(),
        source_revision: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        revoked_roots: Vec::new(),
        next_roots: Vec::new(),
        packages: vec![PluginIndexEntry {
            namespace: "test.namespace".into(),
            package_id: "official.http".into(),
            version: "1.0.0".into(),
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1".into(),
            metadata: test_package_metadata(),
            artifacts: vec![PluginArtifact {
                lane: PluginArtifactLane::Native,
                ..test_artifact_defaults(&digest)
            }],
            permissions_hash: test_permissions_hash(),
            operator_descriptors_digest: digest,
            operator_kinds: Vec::new(),
        }],
    };
    let registry = PluginRegistryService::from_verified_index(
        VerifiedPluginIndex::from_test_index(index),
        "x86_64-unknown-linux-gnu",
        "1.0.0",
        "1.0.0",
    )
    .unwrap();
    let request = InstallRequest {
        package: PackageSelector::parse("official.http@1.0.0").unwrap(),
        mode: RegistryMode::Online,
        accepted_permissions_hash: Some(format!("sha256:{}", "c".repeat(64))),
    };

    // Act
    let mismatched_hash = registry.plan_install(request);
    let safe = registry.with_safe_mode(true);
    let safe_result = safe.plan_install(InstallRequest {
        package: PackageSelector::parse("official.http").unwrap(),
        mode: RegistryMode::Online,
        accepted_permissions_hash: None,
    });

    // Assert
    assert!(matches!(
        mismatched_hash,
        Err(PluginError::Invalid(message)) if message.contains("accepted permissions")
    ));
    assert!(matches!(safe_result, Err(PluginError::SafeMode)));
}

#[test]
fn installation_requires_the_exact_manifest_file_set() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let mut manifest = manifest("demo", &files);
    manifest
        .files
        .insert("extra.txt".into(), "sha256:00".into());

    // Act
    let result = PluginInstaller::new(&root).install_manifest(&manifest, &files);
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert!(matches!(result, Err(PluginError::Invalid(message)) if message.contains("exactly")));
}

#[test]
fn reinstalling_with_changed_content_preserves_the_original_package() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-activation-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let installer = PluginInstaller::new(&root);
    let old_files = BTreeMap::from([("bin/operator".into(), b"old".to_vec())]);

    // Act
    let path = installer
        .install_manifest(&manifest("demo", &old_files), &old_files)
        .expect("first activation");
    let old_contents = fs::read(path.join("bin/operator")).unwrap();

    let new_files = BTreeMap::from([("bin/operator".into(), b"new".to_vec())]);
    let replacement = installer.install_manifest(&manifest("demo", &new_files), &new_files);
    let current_contents = fs::read(path.join("bin/operator")).unwrap();
    let transitions = PluginTransitionLedger::new(root.join(".transitions"))
        .records()
        .expect("read transition ledger");
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert_eq!(old_contents, b"old");
    assert!(matches!(
        replacement,
        Err(PluginError::ImmutablePackageIdentity { .. })
    ));
    assert_eq!(current_contents, b"old");
    assert_eq!(
        transitions.last().map(|record| record.state),
        Some(PluginTransitionState::Rejected)
    );
    assert!(
        transitions
            .last()
            .is_some_and(|record| record.digest.is_some())
    );
}

#[test]
fn reinstalling_identical_content_is_idempotent() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-idempotent-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let installer = PluginInstaller::new(&root);
    let files = BTreeMap::from([("bin/operator".into(), b"same".to_vec())]);
    let package_manifest = manifest("demo", &files);

    // Act
    let first = installer
        .install_manifest(&package_manifest, &files)
        .unwrap();
    let second = installer
        .install_manifest(&package_manifest, &files)
        .unwrap();
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert_eq!(first, second);
}

#[cfg(unix)]
#[test]
fn native_installation_marks_the_entrypoint_executable() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-mode-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);

    // Act
    let path = PluginInstaller::new(&root)
        .install_manifest(&manifest("demo", &files), &files)
        .expect("native install");
    let mode = fs::metadata(path.join("bin/operator"))
        .expect("installed entrypoint")
        .permissions()
        .mode();
    let executable_bits = mode & 0o111;
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert_ne!(executable_bits, 0);
}

#[test]
fn recovery_restores_a_verified_previous_version_and_removes_unconfirmed_staging() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-recovery-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let installer = PluginInstaller::new(&root);
    let files = BTreeMap::from([("bin/operator".into(), b"previous".to_vec())]);
    let package = manifest("demo", &files);
    let destination = installer
        .install_manifest(&package, &files)
        .expect("install previous version");
    let version_dir = destination.parent().expect("package version directory");
    let previous = version_dir.join(".1.0.0.x86_64-unknown-linux-gnu.previous-interrupted-install");
    fs::rename(&destination, &previous).expect("simulate crash after backup rename");
    let staging = version_dir.join(".1.0.0.x86_64-unknown-linux-gnu.staging-interrupted-install");
    fs::create_dir_all(&staging).expect("create incomplete staging");
    fs::write(staging.join("partial"), b"not an install").expect("write partial staging");

    // Act
    let recovered = installer
        .recover_interrupted_installs()
        .expect("recover interrupted install");
    let reference = PluginVersionRef::new("demo", "1.0.0", "x86_64-unknown-linux-gnu")
        .expect("package reference");
    let restored_contents =
        fs::read(destination.join("bin/operator")).expect("restored executable");
    let verification = installer.verify_installed(&reference);
    let staging_exists = staging.exists();
    let previous_exists = previous.exists();
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert_eq!(recovered.removed_staging, 1);
    assert_eq!(recovered.restored_previous, vec![reference]);
    assert!(!staging_exists);
    assert!(!previous_exists);
    assert_eq!(restored_contents, b"previous");
    verification.expect("restored package remains verified");
}

#[test]
fn installed_package_verification_detects_drift_without_executing_it() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-verify-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let installer = PluginInstaller::new(&root);
    installer
        .install_manifest(&package, &files)
        .expect("install package");
    let reference = PluginVersionRef::new(
        package.package_id.clone(),
        package.version.clone(),
        package.target_triple,
    )
    .expect("package reference");

    // Act
    let installed_package = installer
        .verify_installed(&reference)
        .expect("verify package");
    let installed = root
        .join("demo")
        .join("1.0.0")
        .join("x86_64-unknown-linux-gnu")
        .join("bin/operator");
    fs::write(installed, b"tampered").expect("tamper package");
    let drift_result = installer.verify_installed(&reference);
    let transitions = PluginTransitionLedger::new(root.join(".transitions"))
        .records()
        .expect("read transition ledger");
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert_eq!(installed_package.package_id, "demo");
    assert!(matches!(
        drift_result,
        Err(PluginError::Invalid(message)) if message.contains("digest mismatch")
    ));
    assert_eq!(
        transitions.last().map(|record| record.state),
        Some(PluginTransitionState::Quarantined)
    );
    assert!(
        transitions
            .last()
            .is_some_and(|record| record.digest.is_some())
    );
}

#[test]
fn list_installed_reports_verified_packages_as_inactive() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-list-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let installer = PluginInstaller::new(&root);
    installer
        .install_manifest(&package, &files)
        .expect("install package");

    // Act
    let installed = installer.list_installed().expect("list installed packages");
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert_eq!(installed.len(), 1);
    assert_eq!(installed[0].state, PluginState::Verified);
    assert!(!installed[0].active);
}

#[test]
fn uninstall_rejects_packages_with_matching_active_execution_pins() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-uninstall-pinned-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let encoded = serde_json::to_vec(&(&package, &files)).expect("package content");
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(encoded)));
    let installer = PluginInstaller::new(&root);
    installer
        .install_manifest(&package, &files)
        .expect("install package");
    let reference = PluginVersionRef::new(
        package.package_id.clone(),
        package.version.clone(),
        package.target_triple,
    )
    .expect("package reference");
    let mut pins = PluginPins::default();
    pins.pin_verified("demo", "1.0.0", digest, "execution-1");

    // Act
    let result = installer.uninstall(&reference, &pins);
    let still_installed = installer.verify_installed(&reference).is_ok();
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert!(matches!(
        result,
        Err(PluginError::PackagePinned {
            active_executions: 1,
            ..
        })
    ));
    assert!(still_installed);
}

#[test]
fn uninstall_removes_a_verified_package_after_a_clear_pin_query() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-uninstall-clear-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let installer = PluginInstaller::new(&root);
    installer
        .install_manifest(&package, &files)
        .expect("install package");
    let reference = PluginVersionRef::new(
        package.package_id.clone(),
        package.version.clone(),
        package.target_triple,
    )
    .expect("package reference");

    // Act
    installer
        .uninstall(&reference, &PluginPins::default())
        .expect("uninstall unpinned package");
    let installed = installer.list_installed().expect("list installed");
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert!(installed.is_empty());
}

struct UnavailablePinUsage;

impl PinUsageQuery for UnavailablePinUsage {
    fn active_executions(
        &self,
        _package: &PackagePinIdentity,
    ) -> Result<Vec<String>, PinUsageError> {
        Err(PinUsageError::Unavailable)
    }
}

#[test]
fn uninstall_fails_closed_when_host_pin_usage_is_unavailable() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-uninstall-unavailable-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let installer = PluginInstaller::new(&root);
    installer
        .install_manifest(&package, &files)
        .expect("install package");
    let reference = PluginVersionRef::new(
        package.package_id.clone(),
        package.version.clone(),
        package.target_triple,
    )
    .expect("package reference");

    // Act
    let result = installer.uninstall(&reference, &UnavailablePinUsage);
    let still_installed = installer.verify_installed(&reference).is_ok();
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert!(matches!(result, Err(PluginError::PinUsageUnavailable)));
    assert!(still_installed);
}

#[test]
fn tar_zst_installation_verifies_the_manifest_before_activation() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-tar-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let archive = package_archive(&package, &files);

    // Act
    let path = PluginInstaller::new(&root)
        .install_tar_zst(&archive)
        .expect("install verified archive");
    let contents = fs::read(path.join("bin/operator")).unwrap();
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert_eq!(contents, b"operator");
}

#[test]
fn local_tar_zst_preview_and_install_require_the_normalized_permission_hash() {
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-local-consent-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let mut package = manifest("demo", &files);
    package.permissions.network = vec!["https://api.example.test".into()];
    let archive = package_archive(&package, &files);
    let installer = PluginInstaller::new(&root);
    let preview = installer
        .inspect_tar_zst(&archive)
        .expect("validated preview");
    let expected_hash = preview.permissions_hash().expect("normalized hash");

    let mismatched = installer.install_tar_zst_with_consent(&archive, "sha256:wrong");
    let installed = installer
        .install_tar_zst_with_consent(&archive, &expected_hash)
        .expect("matching hash authorizes local install");
    let contents = fs::read(installed.join("bin/operator")).expect("installed entrypoint");
    let _ = fs::remove_dir_all(&root);

    assert!(
        matches!(mismatched, Err(PluginError::Invalid(message)) if message.contains("accepted permissions hash"))
    );
    assert_eq!(contents, b"operator");
}

#[test]
fn tar_zst_extractor_rejects_traversal_and_non_regular_entries() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-adversarial-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);

    let mut traversal_tar = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut traversal_tar);
        append_tar_file(
            &mut builder,
            "manifest.json",
            &serde_json::to_vec(&package).unwrap(),
        );
        append_tar_file(&mut builder, "safe-name", b"nope");
        builder.finish().unwrap();
    }
    let manifest_bytes = serde_json::to_vec(&package).unwrap();
    let entry_offset = 512 + manifest_bytes.len().div_ceil(512) * 512;
    let header = &mut traversal_tar[entry_offset..entry_offset + 512];
    header[..100].fill(0);
    header[..b"../escape".len()].copy_from_slice(b"../escape");
    header[148..156].fill(b' ');
    let checksum = header.iter().map(|byte| u32::from(*byte)).sum::<u32>();
    header[148..156].copy_from_slice(format!("{checksum:06o}\0 ").as_bytes());
    let traversal = StreamEncodeAll(Cursor::new(traversal_tar), 0).unwrap();
    let installer = PluginInstaller::new(&root);

    let mut symlink_tar = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut symlink_tar);
        append_tar_file(
            &mut builder,
            "manifest.json",
            &serde_json::to_vec(&package).unwrap(),
        );
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Symlink);
        header.set_size(0);
        header.set_link_name("../escape").unwrap();
        header.set_cksum();
        builder
            .append_data(&mut header, "bin/operator", IoEmpty())
            .unwrap();
        builder.finish().unwrap();
    }
    let symlink = StreamEncodeAll(Cursor::new(symlink_tar), 0).unwrap();

    // Act
    let traversal_result = installer.install_tar_zst(&traversal);
    let symlink_result = installer.install_tar_zst(&symlink);
    let root_exists = root.exists();

    // Assert
    assert!(matches!(
        traversal_result,
        Err(PluginError::Invalid(message)) if message.contains("unsafe package path")
    ));
    assert!(matches!(
        symlink_result,
        Err(PluginError::Invalid(message)) if message.contains("unsupported archive entry")
    ));
    assert!(!root_exists);
}

#[test]
fn indexed_tar_zst_requires_the_exact_signed_asset_and_metadata() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-indexed-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let archive = package_archive(&package, &files);
    let entry = PluginIndexEntry {
        namespace: "test.namespace".into(),
        package_id: package.package_id.clone(),
        version: package.version.clone(),
        engine_compatibility: package.engine_compatibility.clone(),
        protocol_compatibility: package.protocol_compatibility.clone(),
        metadata: test_package_metadata(),
        artifacts: Vec::new(),
        permissions_hash: package.permissions_hash().unwrap(),
        operator_descriptors_digest: DescriptorDigest::from_descriptors(&package.operators)
            .unwrap()
            .as_str()
            .into(),
        operator_kinds: Vec::new(),
    };
    let artifact = PluginArtifact {
        lane: PluginArtifactLane::Native,
        profile: package.execution_profile,
        mode: PluginArtifactMode::Sidecar,
        target_triple: Some(package.target_triple.clone()),
        executable_path: package.executable.clone(),
        executable_sha256: package.files[&package.executable].clone(),
        asset_name: "demo.tar.zst".into(),
        download_url: "https://example.invalid/demo.tar.zst".into(),
        mirror_urls: Vec::new(),
        sha256: format!("sha256:{}", hex::encode(Sha256::digest(&archive))),
        compressed_size: archive.len() as u64,
        unpacked_size: 1024,
        capabilities: Vec::new(),
        permissions: package.permissions.clone(),
        operator_descriptors_digest: DescriptorDigest::from_descriptors(&package.operators)
            .unwrap()
            .as_str()
            .into(),
    };
    let installer = PluginInstaller::new(&root);
    let consent = PluginConsent::approved(PluginConsentKey::for_index(&entry).unwrap());

    // Act
    let missing_consent = installer.install_indexed_tar_zst_with_consent_from_registry(
        &entry,
        &artifact,
        &archive,
        None,
        "local_unverified",
    );
    installer
        .install_indexed_tar_zst_with_consent_from_registry(
            &entry,
            &artifact,
            &archive,
            Some(&consent),
            "local_unverified",
        )
        .expect("install with the exact consent");
    installer
        .install_indexed_tar_zst_from_registry(&entry, &artifact, &archive, "local_unverified")
        .expect("install indexed archive");
    let mut tampered = archive;
    tampered[0] ^= 1;
    let tampered_result = installer.install_indexed_tar_zst_from_registry(
        &entry,
        &artifact,
        &tampered,
        "local_unverified",
    );
    let _ = fs::remove_dir_all(&root);

    // Assert
    assert!(matches!(
        missing_consent,
        Err(PluginError::ConsentRequired { .. })
    ));
    assert!(matches!(
        tampered_result,
        Err(PluginError::Invalid(message)) if message.contains("digest")
    ));
}

#[test]
fn verified_index_archive_route_checks_the_signed_entry_and_consent_hash() {
    // Arrange
    let root = EnvTempDir().join(format!(
        "flektor-plugin-manager-verified-{}-{}",
        ProcessId(),
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let archive = package_archive(&package, &files);
    let artifact = PluginArtifact {
        lane: PluginArtifactLane::Native,
        profile: package.execution_profile,
        mode: PluginArtifactMode::Sidecar,
        target_triple: Some(package.target_triple.clone()),
        executable_path: package.executable.clone(),
        executable_sha256: package.files[&package.executable].clone(),
        asset_name: "demo.tar.zst".into(),
        download_url: "https://example.invalid/demo.tar.zst".into(),
        mirror_urls: Vec::new(),
        sha256: format!("sha256:{}", hex::encode(Sha256::digest(&archive))),
        compressed_size: archive.len() as u64,
        unpacked_size: 1,
        capabilities: Vec::new(),
        permissions: package.permissions.clone(),
        operator_descriptors_digest: DescriptorDigest::from_descriptors(&package.operators)
            .unwrap()
            .as_str()
            .into(),
    };
    let entry = PluginIndexEntry {
        namespace: "test.namespace".into(),
        package_id: package.package_id.clone(),
        version: package.version.clone(),
        engine_compatibility: package.engine_compatibility.clone(),
        protocol_compatibility: package.protocol_compatibility.clone(),
        metadata: test_package_metadata(),
        artifacts: vec![artifact],
        permissions_hash: package.permissions_hash().unwrap(),
        operator_descriptors_digest: DescriptorDigest::from_descriptors(&package.operators)
            .unwrap()
            .as_str()
            .into(),
        operator_kinds: Vec::new(),
    };
    let consent_key = PluginConsentKey::for_index(&entry).unwrap();
    let index = PluginIndex::for_registry(
        "registry",
        "1.0.0",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        vec![entry],
    )
    .unwrap();
    let verified = VerifiedPluginIndex::from_test_index(index);
    let installer = PluginInstaller::new(&root);
    let accepted_hash = package.permissions_hash().unwrap();

    let preview = installer
        .verify_indexed_tar_zst(&verified, "demo.tar.zst", &archive)
        .unwrap();
    // Act
    let rejected = installer.install_verified_indexed_tar_zst_with_consent(
        &verified,
        "demo.tar.zst",
        &archive,
        "sha256:wrong",
    );
    let consent = PluginConsent::approved_with_disclosure(
        consent_key,
        ConsentDisclosure::for_target(&package.target_triple),
        "registry",
    );
    let installed = installer.install_verified_indexed_tar_zst_with_trust(
        &verified,
        "demo.tar.zst",
        &archive,
        &consent,
    );
    let (installed_path, installed_trust) = installed.as_ref().expect("verified install proof");
    let executable_path = installed_path.join(&preview.executable);
    let trust_binds_executable = installed_trust.binds_executable(&executable_path);
    let package_ref = PluginVersionRef::new(
        package.package_id.clone(),
        package.version.clone(),
        package.target_triple.clone(),
    )
    .expect("package reference");
    let (verified_installed, install_receipt) = installer
        .verified_installed_native_with_receipt(&package_ref)
        .expect("installed package receipt");
    let receipt_binds_executable = install_receipt.binds_executable(&executable_path);
    let receipt_descriptor_digest_matches = install_receipt
        .descriptors_sha256()
        .is_some_and(|digest| digest == verified_installed.descriptor_digest());
    let registry = PluginRegistryService::from_verified_index(
        verified.clone(),
        package.target_triple,
        "1.0.0",
        "1.0.0",
    )
    .expect("registry from verified index");
    let confirmed = registry
        .plan_install(InstallRequest {
            package: PackageSelector::parse("demo").unwrap(),
            mode: RegistryMode::Offline,
            accepted_permissions_hash: Some(accepted_hash),
        })
        .expect("install plan")
        .confirm()
        .expect("accepted hash consent");
    let (confirmed_path, confirmed_trust) = confirmed
        .install_with_trust(&installer, &archive)
        .expect("confirmed install proof");
    let confirmed_executable = confirmed_path.join(&preview.executable);
    let confirmed_trust_binds_executable = confirmed_trust.binds_executable(&confirmed_executable);
    let mut altered = archive;
    altered[0] ^= 1;
    let altered_result = installer.verify_indexed_tar_zst(&verified, "demo.tar.zst", &altered);
    let _ = fs::remove_dir_all(root);

    // Assert
    assert_eq!(preview.package_id, "demo");
    assert!(
        matches!(rejected, Err(PluginError::Invalid(message)) if message.contains("permissions"))
    );
    assert!(installed.is_ok());
    assert!(trust_binds_executable);
    assert!(receipt_binds_executable);
    assert!(receipt_descriptor_digest_matches);
    assert!(confirmed_trust_binds_executable);
    assert!(
        matches!(altered_result, Err(PluginError::Invalid(message)) if message.contains("digest"))
    );
}

#[test]
fn native_manifest_builder_hashes_the_compiled_executable_and_lane() {
    // Arrange
    let executable = EnvCurrentExe().expect("current test executable");

    // Act
    let (manifest, files) =
        PluginPackageManifest::native_from_executable(NativePluginPackageInput {
            package_id: "flektor-http".into(),
            version: "1.0.0".into(),
            target_triple: "x86_64-unknown-linux-gnu".into(),
            executable: "bin/flektor-http-sidecar".into(),
            executable_path: executable,
            execution_profile: ComponentExecutionPolicy::TrustedNative,
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1".into(),
            permissions: PluginPermissions::default(),
            capabilities: Default::default(),
            operators: vec![OperatorDescriptor {
                kind: "FLEKTOR.HTTP:REQUEST".into(),
                schema_version: 1,
                label: "HTTP request".into(),
                description: "HTTP request".into(),
                category: "integrations".into(),
                icon: "globe".into(),
                config_schema: serde_json::json!({"type": "object"})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                output_schema: serde_json::json!({"type": "object"})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                graph_rules: serde_json::json!({})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                capabilities: vec!["http".into(), "external".into()],
                required_ports: vec!["http".into()],
                required_assets: Vec::new(),
                ..Default::default()
            }],
            provenance: test_provenance(),
        })
        .expect("manifest");

    // Assert
    assert_eq!(manifest.lane, PluginArtifactLane::Native);
    assert_eq!(manifest.files.len(), 1);
    assert_eq!(
        manifest.files.keys().next().unwrap(),
        "bin/flektor-http-sidecar"
    );
    assert_eq!(manifest.files.len(), files.len());
}

#[test]
fn an_encoded_archive_is_reproducible_and_readable_by_the_installer() {
    // Arrange
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let manifest = manifest("acme-http", &files);
    let changed = BTreeMap::from([("bin/operator".into(), b"changed".to_vec())]);

    // Act
    let archive = manifest.encode_tar_zst(&files).expect("encode package");
    let repeated = manifest.encode_tar_zst(&files).expect("encode package");
    let inspected = PluginInstaller::new(PathPathBuf::new())
        .inspect_tar_zst(&archive)
        .expect("inspect package");

    // Assert
    assert_eq!(archive, repeated);
    assert_eq!(inspected.package_id, "acme-http");
    assert_eq!(inspected.files, manifest.files);
    for files in [changed, BTreeMap::new()] {
        assert!(matches!(
            manifest.encode_tar_zst(&files),
            Err(PluginError::Invalid(_))
        ));
    }
}

#[test]
fn package_manifest_accepts_catalog_owned_namespace_entries() {
    // Arrange
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let mut manifest = manifest("acme-http", &files);
    manifest.operators.push(OperatorDescriptor {
        kind: "FLEKTOR.HTTP:REQUEST".into(),
        schema_version: 1,
        label: "HTTP request".into(),
        description: "HTTP request".into(),
        category: "integrations".into(),
        icon: "globe".into(),
        config_schema: Default::default(),
        output_schema: Default::default(),
        graph_rules: Default::default(),
        capabilities: Vec::new(),
        required_ports: Vec::new(),
        required_assets: Vec::new(),
        ..Default::default()
    });

    // Act
    let result = manifest.validate();

    // Assert
    assert!(result.is_ok());
}

#[test]
fn index_rejects_duplicate_targets_and_malformed_digests_before_use() {
    // Arrange
    let valid_digest = format!("sha256:{}", "a".repeat(64));
    let artifact = PluginArtifact {
        lane: PluginArtifactLane::Native,
        ..test_artifact_defaults(&valid_digest)
    };
    let mut index = PluginIndex {
        registry: "first-party".into(),
        schema: "flektor.plugin-index/v1".into(),
        sequence: 1,
        generated_at: Utc::now(),
        expires_at: Utc::now() + chrono::Duration::hours(1),
        release: "v1.0.0".into(),
        source_revision: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        revoked_roots: Vec::new(),
        next_roots: Vec::new(),
        packages: vec![PluginIndexEntry {
            namespace: "test.namespace".into(),
            package_id: "demo".into(),
            version: "1.0.0".into(),
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1".into(),
            metadata: test_package_metadata(),
            artifacts: vec![artifact.clone(), artifact],
            permissions_hash: test_permissions_hash(),
            operator_descriptors_digest: valid_digest,
            operator_kinds: Vec::new(),
        }],
    };

    // Act
    let duplicate_result = index.validate();
    index.packages[0].artifacts.truncate(1);
    index.packages[0].permissions_hash = "sha256:not-a-digest".into();
    let malformed_result = index.validate();

    // Assert
    assert!(matches!(
        duplicate_result,
        Err(PluginError::Invalid(message)) if message.contains("duplicate artifacts")
    ));
    assert!(matches!(
        malformed_result,
        Err(PluginError::Invalid(message)) if message.contains("permissions hash")
    ));
}

#[test]
fn first_party_index_validates_declared_catalog_packages() {
    // Arrange
    let digest = format!("sha256:{}", "a".repeat(64));
    let entry = |package_id: &str| PluginIndexEntry {
        namespace: "test.namespace".into(),
        package_id: package_id.into(),
        version: "1.0.0".into(),
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1".into(),
        metadata: test_package_metadata(),
        artifacts: vec![PluginArtifact {
            lane: PluginArtifactLane::Native,
            target_triple: Some("x86_64-unknown-linux-gnu".into()),
            asset_name: format!("{package_id}.tar.zst"),
            download_url: format!("https://example.invalid/{package_id}.tar.zst"),
            sha256: digest.clone(),
            compressed_size: 1,
            unpacked_size: 1,
            ..test_artifact_defaults(&digest)
        }],
        permissions_hash: test_permissions_hash(),
        operator_descriptors_digest: digest.clone(),
        operator_kinds: Vec::new(),
    };
    let index = PluginIndex::first_party(
        "1.0.0-local",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        vec![entry("flektor-http")],
    )
    .expect("complete first-party index");

    // Act
    let invalid_result = PluginIndex::first_party(
        "1.0.0-local",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        vec![PluginIndexEntry {
            namespace: "test.namespace".into(),
            package_id: "flektor-http".into(),
            version: "invalid".into(),
            ..entry("flektor-http")
        }],
    );

    // Assert
    assert_eq!(index.packages.len(), 1);
    assert!(invalid_result.is_err());
}

#[test]
fn install_rejects_a_target_with_both_native_and_portable_wasm_artifacts() {
    // Arrange
    let digest = format!("sha256:{}", "a".repeat(64));
    let native = PluginArtifact {
        asset_name: "demo-linux.tar.zst".into(),
        ..test_artifact_defaults(&digest)
    };
    let wasm = PluginArtifact {
        asset_name: "demo-portable.tar.zst".into(),
        ..test_wasm_artifact_defaults(&digest)
    };
    let entry = PluginIndexEntry {
        package_id: "demo".into(),
        namespace: "demo.ns".into(),
        version: "1.0.0".into(),
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1".into(),
        metadata: test_package_metadata(),
        artifacts: vec![native, wasm],
        permissions_hash: test_permissions_hash(),
        operator_descriptors_digest: digest,
        operator_kinds: Vec::new(),
    };
    let index = PluginIndex::first_party(
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        vec![entry],
    )
    .expect("multi-variant index");
    let registry = PluginRegistryService::from_verified_index(
        VerifiedPluginIndex::from_test_index(index),
        "x86_64-unknown-linux-gnu",
        "1.0.0",
        "1.0.0",
    )
    .expect("registry");

    // Act
    let result = registry.plan_install(InstallRequest {
        package: PackageSelector::parse("demo").expect("selector"),
        mode: RegistryMode::Online,
        accepted_permissions_hash: None,
    });

    // Assert
    assert!(matches!(result, Err(PluginError::AmbiguousArtifact { .. })));
}

#[test]
fn index_rejects_a_package_with_an_unindexed_dependency() {
    // Arrange
    let digest = format!("sha256:{}", "a".repeat(64));
    let mut metadata = test_package_metadata();
    metadata.dependencies.push(PluginDependency {
        package_id: "missing-runtime".into(),
        version_compatibility: "^1.0.0".into(),
    });
    let entry = PluginIndexEntry {
        package_id: "demo".into(),
        namespace: "demo.ns".into(),
        version: "1.0.0".into(),
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1".into(),
        metadata,
        artifacts: vec![test_artifact_defaults(&digest)],
        permissions_hash: test_permissions_hash(),
        operator_descriptors_digest: digest,
        operator_kinds: Vec::new(),
    };
    let index = PluginIndex::first_party(
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        vec![entry],
    );

    // Act
    let result = index.expect_err("missing runtime dependency must invalidate the index");

    // Assert
    assert!(matches!(
        result,
        PluginError::Invalid(message) if message.contains("dependency is missing")
    ));
}

#[test]
fn index_rejects_http_artifact_and_mirror_urls() {
    // Arrange
    let digest = format!("sha256:{}", "a".repeat(64));
    let artifact = PluginArtifact {
        download_url: "http://example.invalid/demo.tar.zst".into(),
        ..test_artifact_defaults(&digest)
    };
    let entry = PluginIndexEntry {
        package_id: "demo".into(),
        namespace: "demo.ns".into(),
        version: "1.0.0".into(),
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1".into(),
        metadata: test_package_metadata(),
        artifacts: vec![artifact],
        permissions_hash: test_permissions_hash(),
        operator_descriptors_digest: digest,
        operator_kinds: Vec::new(),
    };
    let index = PluginIndex::first_party(
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        vec![entry],
    );

    // Act
    let result = index.expect_err("non-HTTPS URL must invalidate the index");

    // Assert
    assert!(matches!(
        result,
        PluginError::Invalid(message) if message.contains("HTTPS URL")
    ));
}

#[test]
fn plugin_state_pins_signatures_and_wasm_manifest_preserve_their_contracts() {
    // Arrange
    let package = PluginVersionRef::new("demo", "2.3.4", "wasm32-wasi").expect("package");
    let mut pins = PluginPins::default();
    pins.pin("demo", "2.3.4", "execution-1");
    let wasm_path = EnvCurrentExe().expect("current executable");

    // Act
    let wasm = PluginPackageManifest::wasm_from_component(WasmPluginPackageInput {
        package_id: "demo".into(),
        version: "2.3.4".into(),
        component: "component.wasm".into(),
        component_path: wasm_path,
        execution_profile: ComponentExecutionPolicy::Isolated,
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1".into(),
        permissions: PluginPermissions::default(),
        capabilities: Default::default(),
        operators: Vec::new(),
        provenance: test_provenance(),
    })
    .expect("wasm manifest");
    let pin = PluginPin::new(package.clone(), "registry").expect("pin");
    let decoded = PluginSignature::decode("aGVsbG8=").expect("signature");
    let invalid_signature = PluginSignature::decode("!");
    pins.unpin_execution("execution-1");

    // Assert
    assert_eq!(package.package_major().unwrap(), 2);
    assert_eq!(package_major("v2.3.4").unwrap(), 2);
    assert_eq!(PluginState::Verified.as_storage(), "verified");
    assert_eq!(PluginState::Failed.as_storage(), "failed");
    assert_eq!(
        PluginState::from_storage("healthy").unwrap(),
        PluginState::Verified
    );
    assert_eq!(
        PluginState::from_storage("unhealthy").unwrap(),
        PluginState::Failed
    );
    assert!(PluginState::from_storage("unknown").is_err());
    assert!(!pins.is_pinned("demo", "2.3.4"));
    assert_eq!(pin.owner, "registry");
    assert_eq!(decoded, b"hello");
    assert!(invalid_signature.is_err());
    assert_eq!(wasm.0.lane, PluginArtifactLane::Wasm);
    assert!(wasm.0.target_triple.is_empty());
}

#[test]
fn trust_store_accepts_signed_indexes_and_rejects_bad_or_older_sequences() {
    // Arrange
    let digest = format!("sha256:{}", "a".repeat(64));
    let entry = PluginIndexEntry {
        namespace: "test.namespace".into(),
        package_id: "demo".into(),
        version: "1.0.0".into(),
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1".into(),
        metadata: test_package_metadata(),
        artifacts: vec![PluginArtifact {
            lane: PluginArtifactLane::Native,
            ..test_artifact_defaults(&digest)
        }],
        permissions_hash: test_permissions_hash(),
        operator_descriptors_digest: digest,
        operator_kinds: Vec::new(),
    };
    let index = PluginIndex::for_registry(
        "registry",
        "1.0.0",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        vec![entry],
    )
    .expect("index");
    let bytes = serde_json::to_vec(&index).expect("index bytes");
    let key_pkcs8 = SignatureEd25519KeyPair::generate_pkcs8(&RandSystemRandom::new()).expect("key");
    let key_pair = SignatureEd25519KeyPair::from_pkcs8(key_pkcs8.as_ref()).expect("key pair");
    let signature = key_pair.sign(&bytes);
    let mut trust = PluginTrustStore::new(vec![TrustRoot {
        id: "test".into(),
        public_key: key_pair.public_key().as_ref().to_vec(),
        status: RootStatus::Active,
        not_after: None,
    }]);

    // Act
    let accepted = trust.verify_index("registry", &bytes, signature.as_ref());
    let exact_replay = trust.verify_index("registry", &bytes, signature.as_ref());
    let bad_signature = trust.verify_index("other", &bytes, b"bad");
    let mut altered_bytes = bytes.clone();
    altered_bytes.push(b' ');
    let altered = trust.verify_index("registry", &altered_bytes, signature.as_ref());
    let mut expired = index.clone();
    expired.generated_at = Utc::now() - chrono::Duration::hours(2);
    expired.expires_at = Utc::now() - chrono::Duration::hours(1);
    let expired_bytes = serde_json::to_vec(&expired).expect("expired bytes");
    let expired_signature = key_pair.sign(&expired_bytes);
    let expired_result = trust.verify_index("registry", &expired_bytes, expired_signature.as_ref());
    let mut equivocated = index.clone();
    equivocated.release = "v1.0.1-different-bytes".into();
    let equivocated_bytes = serde_json::to_vec(&equivocated).expect("equivocated bytes");
    let equivocated_signature = key_pair.sign(&equivocated_bytes);
    let sequence_conflict = trust.verify_index(
        "registry",
        &equivocated_bytes,
        equivocated_signature.as_ref(),
    );
    let mut older = index;
    older.sequence = 2;
    let older_bytes = serde_json::to_vec(&older).expect("older bytes");
    let older_signature = key_pair.sign(&older_bytes);
    trust
        .restore_accepted_sequence("registry", 3)
        .expect("restore sequence");
    let rollback = trust.verify_index("registry", &older_bytes, older_signature.as_ref());

    // Assert
    assert!(accepted.is_ok());
    assert!(exact_replay.is_ok());
    assert!(matches!(
        sequence_conflict,
        Err(PluginError::SequenceConflict { sequence: 1 })
    ));
    assert!(matches!(bad_signature, Err(PluginError::Signature)));
    assert!(matches!(altered, Err(PluginError::Signature)));
    assert!(matches!(expired_result, Err(PluginError::Expired)));
    assert!(matches!(rollback, Err(PluginError::Rollback { .. })));
    assert_eq!(trust.accepted_sequence("registry"), Some(3));

    let directory = tempfile::tempdir().expect("ledger directory");
    let ledger = directory.path().join("sequences.json");
    let mut persistent = PluginTrustStore::with_sequence_ledger(
        vec![TrustRoot {
            id: "test".into(),
            public_key: key_pair.public_key().as_ref().to_vec(),
            status: RootStatus::Active,
            not_after: None,
        }],
        &ledger,
    )
    .expect("persistent trust store");
    persistent
        .verify_index("registry", &bytes, signature.as_ref())
        .expect("persist sequence");
    persistent
        .restore_accepted_sequence("registry", 3)
        .expect("persist restored sequence");
    let mut restored = PluginTrustStore::with_sequence_ledger(
        vec![TrustRoot {
            id: "test".into(),
            public_key: key_pair.public_key().as_ref().to_vec(),
            status: RootStatus::Active,
            not_after: None,
        }],
        &ledger,
    )
    .expect("restore trust store");
    assert_eq!(restored.accepted_sequence("registry"), Some(3));
    assert!(matches!(
        restored.verify_index("registry", &older_bytes, older_signature.as_ref()),
        Err(PluginError::Rollback { .. })
    ));
}

#[test]
fn package_id_namespace_and_operator_kind_remain_distinct() {
    // Arrange
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let mut colliding_namespace = manifest("FLEKTOR.HTTP", &files);
    colliding_namespace.operators.push(OperatorDescriptor {
        kind: "FLEKTOR.HTTP:REQUEST".into(),
        schema_version: 1,
        label: "HTTP request".into(),
        description: "HTTP request".into(),
        category: "integrations".into(),
        icon: "globe".into(),
        config_schema: Default::default(),
        output_schema: Default::default(),
        graph_rules: Default::default(),
        capabilities: Vec::new(),
        required_ports: Vec::new(),
        required_assets: Vec::new(),
        ..Default::default()
    });
    let mut colliding_kind = colliding_namespace.clone();
    colliding_kind.package_id = "FLEKTOR.HTTP:REQUEST".into();
    let mut distinct = colliding_namespace.clone();
    distinct.package_id = "flektor-http".into();

    // Act
    let namespace_error = colliding_namespace.validate();
    let kind_error = colliding_kind.validate();
    let accepted = distinct.validate();

    // Assert
    assert!(matches!(
        namespace_error,
        Err(PluginError::Invalid(message)) if message.contains("namespace")
    ));
    assert!(matches!(
        kind_error,
        Err(PluginError::Invalid(message)) if message.contains("operator kind")
    ));
    accepted.expect("distinct package identity is valid");
}

#[test]
fn registry_modes_record_transport_without_fetching_bytes() {
    // Arrange
    let digest = format!("sha256:{}", "a".repeat(64));
    let index = PluginIndex {
        registry: "first-party".into(),
        schema: "flektor.plugin-index/v1".into(),
        sequence: 4,
        generated_at: Utc::now(),
        expires_at: Utc::now() + chrono::Duration::hours(1),
        release: "v1.0.0".into(),
        source_revision: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        revoked_roots: Vec::new(),
        next_roots: Vec::new(),
        packages: vec![PluginIndexEntry {
            namespace: "test.namespace".into(),
            package_id: "official.http".into(),
            version: "1.0.0".into(),
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1".into(),
            metadata: test_package_metadata(),
            artifacts: vec![PluginArtifact {
                lane: PluginArtifactLane::Native,
                asset_name: "official-http.tar.zst".into(),
                download_url: "https://example.invalid/http.tar.zst".into(),
                sha256: digest.clone(),
                compressed_size: 1,
                unpacked_size: 1,
                ..test_artifact_defaults(&digest)
            }],
            permissions_hash: test_permissions_hash(),
            operator_descriptors_digest: digest,
            operator_kinds: Vec::new(),
        }],
    };
    let registry = PluginRegistryService::from_verified_index(
        VerifiedPluginIndex::from_test_index(index),
        "x86_64-unknown-linux-gnu",
        "1.0.0",
        "1.0.0",
    )
    .expect("valid verified index");
    let modes = [
        RegistryMode::Online,
        RegistryMode::Offline,
        RegistryMode::Private,
        RegistryMode::Mirror,
    ];

    // Act
    let planned: Vec<_> = modes
        .into_iter()
        .map(|mode| {
            registry
                .plan_install(InstallRequest {
                    package: PackageSelector::parse("official.http").unwrap(),
                    mode,
                    accepted_permissions_hash: None,
                })
                .expect("plan")
                .mode
        })
        .collect();

    // Assert
    assert_eq!(planned, modes);
}

#[test]
fn missing_package_provenance_fails_closed() {
    // Arrange
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let mut manifest = manifest("flektor-http", &files);
    manifest.provenance.source_revision.clear();

    // Act
    let result = manifest.validate();

    // Assert
    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("provenance")
    ));
}

#[test]
fn plugin_unpack_rejects_windows_reserved_and_absolute_paths() {
    // Arrange
    let unsafe_paths = [
        "/etc/passwd",
        "C:/Windows/system32",
        "C:\\Windows",
        "\\\\server\\share\\file",
        "../escape",
        "bin//operator",
        "bin/CON",
        "bin/nul.txt",
        "bin/COM1",
        "bin/lpt9.log",
        "data/file.txt:stream",
        "bin/operator.",
        "bin/operator ",
    ];
    let portable_paths = [
        "bin/operator",
        "bin/console",
        "lib/communication.so",
        "data/.gitkeep",
        "bin/com10",
        "share/a.b.c",
    ];

    // Act
    let accepted_unsafe: Vec<_> = unsafe_paths
        .iter()
        .filter(|path| validate_relative_path(path).is_ok())
        .collect();
    let rejected_portable: Vec<_> = portable_paths
        .iter()
        .filter(|path| validate_relative_path(path).is_err())
        .collect();

    // Assert
    assert!(accepted_unsafe.is_empty(), "accepted: {accepted_unsafe:?}");
    assert!(
        rejected_portable.is_empty(),
        "rejected: {rejected_portable:?}"
    );
}

#[test]
fn index_signed_for_another_registry_is_rejected_even_with_a_valid_signature() {
    // Arrange
    let index = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("valid index");
    let signer = IndexSigner::generate("stable-root");
    let (bytes, signature) = signer.sign(&index);
    let mut trust = PluginTrustStore::new(vec![signer.trust_root()]);

    // Act
    let result = trust.verify_index("private", &bytes, &signature);

    // Assert
    assert!(matches!(result, Err(PluginError::RegistryMismatch)));
}

#[test]
fn index_signed_only_by_a_revoked_or_expired_root_is_rejected() {
    // Arrange
    let index = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("valid index");
    let signer = IndexSigner::generate("retired-root");
    let (bytes, signature) = signer.sign(&index);
    let revoked_root = TrustRoot {
        status: RootStatus::Revoked,
        ..signer.trust_root()
    };
    let expired_root = TrustRoot {
        not_after: Some(Utc::now() - chrono::Duration::seconds(1)),
        ..signer.trust_root()
    };

    // Act
    let revoked =
        PluginTrustStore::new(vec![revoked_root]).verify_index("stable", &bytes, &signature);
    let expired =
        PluginTrustStore::new(vec![expired_root]).verify_index("stable", &bytes, &signature);

    // Assert
    assert!(matches!(revoked, Err(PluginError::RootRevoked)));
    assert!(matches!(expired, Err(PluginError::RootExpired)));
}

#[test]
fn signed_by_reports_the_verifying_root() {
    // Arrange
    let index = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("valid index");
    let signer = IndexSigner::generate("active-root");
    let (bytes, signature) = signer.sign(&index);
    let mut trust = PluginTrustStore::new(vec![signer.trust_root()]);

    // Act
    let verified = trust
        .verify_index("stable", &bytes, &signature)
        .expect("valid signature");

    // Assert
    assert_eq!(verified.signed_by(), "active-root");
}

#[test]
fn revoked_roots_in_a_valid_index_persist_and_survive_a_restart() {
    // Arrange
    let directory = tempfile::tempdir().expect("ledger directory");
    let ledger_path = directory.path().join("trust-ledger.json");
    let active = IndexSigner::generate("active-root");
    let compromised = IndexSigner::generate("compromised-root");
    let mut revocation = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("valid index");
    revocation.revoked_roots.push(compromised.id.clone());
    let (revocation_bytes, revocation_signature) = active.sign(&revocation);
    let roots = vec![active.trust_root(), compromised.trust_root()];
    let mut trust = PluginTrustStore::with_sequence_ledger(roots.clone(), &ledger_path)
        .expect("persistent trust store");

    // Act
    let verified = trust
        .verify_index("stable", &revocation_bytes, &revocation_signature)
        .expect("revocation index is signed by an active root");
    let mut restarted =
        PluginTrustStore::with_sequence_ledger(roots, &ledger_path).expect("restarted store");
    let mut compromised_index = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("valid index");
    compromised_index.sequence = 2;
    let (compromised_bytes, compromised_signature) = compromised.sign(&compromised_index);
    let rejected = restarted.verify_index("stable", &compromised_bytes, &compromised_signature);

    // Assert
    assert_eq!(verified.signed_by(), "active-root");
    assert!(matches!(rejected, Err(PluginError::RootRevoked)));
    let persisted: serde_json::Value =
        serde_json::from_slice(&fs::read(&ledger_path).expect("persisted ledger"))
            .expect("ledger JSON");
    assert_eq!(
        persisted.get("schema").and_then(serde_json::Value::as_str),
        Some("flektor.plugin-trust-ledger/v1")
    );
    assert!(persisted["revokedRoots"].as_array().is_some_and(|roots| {
        roots
            .iter()
            .any(|root| root.as_str() == Some("compromised-root"))
    }));
}

#[test]
fn known_revocations_from_another_cache_ledger_block_offline_index_reuse() {
    // Arrange
    let directory = tempfile::tempdir().expect("ledger directory");
    let primary_path = directory.path().join("bundle-trust-ledger.json");
    let known_path = directory.path().join("local-trust-ledger.json");
    let signer = IndexSigner::generate("compromised-root");
    let index = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("valid index");
    let (bytes, signature) = signer.sign(&index);
    fs::write(
        &known_path,
        serde_json::to_vec(&serde_json::json!({
            "schema": "flektor.plugin-trust-ledger/v1",
            "sequences": {},
            "sequenceDigests": {},
            "revokedRoots": ["compromised-root"]
        }))
        .expect("serialize revocation ledger"),
    )
    .expect("write known revocation ledger");
    let mut trust = PluginTrustStore::with_sequence_ledger_and_known_revocations(
        vec![signer.trust_root()],
        &primary_path,
        [known_path],
    )
    .expect("trust store with known revocations");

    // Act
    let result = trust.verify_index_for_offline_reuse("stable", &bytes, &signature, Utc::now());

    // Assert
    assert!(matches!(result, Err(PluginError::RootRevoked)));
}

#[test]
fn offline_index_reuse_keeps_the_accepted_sequence_after_metadata_expires() {
    // Arrange
    let directory = tempfile::tempdir().expect("ledger directory");
    let ledger_path = directory.path().join("trust-ledger.json");
    let accepted_at = Utc::now() - chrono::Duration::days(2);
    let signer = IndexSigner::generate("stable-root");
    let index = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        accepted_at - chrono::Duration::hours(1),
        accepted_at + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("valid previously accepted index");
    let (bytes, signature) = signer.sign(&index);
    fs::write(
        &ledger_path,
        serde_json::to_vec(&serde_json::json!({
            "schema": "flektor.plugin-trust-ledger/v1",
            "sequences": { "stable": 2 },
            "sequenceDigests": {},
            "revokedRoots": []
        }))
        .expect("serialize newer trust ledger"),
    )
    .expect("write newer trust ledger");
    let mut trust = PluginTrustStore::with_sequence_ledger(vec![signer.trust_root()], &ledger_path)
        .expect("trust store with newer accepted sequence");

    // Act
    let verified = trust.verify_index_for_offline_reuse("stable", &bytes, &signature, accepted_at);

    // Assert
    assert!(verified.is_ok());
    assert_eq!(trust.accepted_sequence("stable"), Some(2));
}

#[test]
fn a_root_cannot_revoke_itself_in_the_index_it_signs() {
    // Arrange
    let signer = IndexSigner::generate("active-root");
    let mut index = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("valid index");
    index.revoked_roots.push(signer.id.clone());
    let (bytes, signature) = signer.sign(&index);
    let mut trust = PluginTrustStore::new(vec![signer.trust_root()]);

    // Act
    let result = trust.verify_index("stable", &bytes, &signature);

    // Assert
    assert!(matches!(
        result,
        Err(PluginError::Invalid(message)) if message.contains("cannot revoke its own")
    ));
}

#[test]
fn simultaneous_ledger_writes_keep_every_accepted_sequence() {
    // Arrange
    let directory = tempfile::tempdir().expect("ledger directory");
    let ledger_path = directory.path().join("trust-ledger.json");
    let start = Barrier::new(8);

    // Act
    let results = scope(|threads| {
        (0..8_u64)
            .map(|writer| {
                let (start, ledger_path) = (&start, &ledger_path);
                threads.spawn(move || {
                    let mut ledger = TrustLedger::default();
                    ledger.sequences.insert("shared".into(), writer);
                    ledger.sequences.insert(format!("own-{writer}"), 1);
                    start.wait();
                    ledger.persist(ledger_path)
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|writer| writer.join().expect("ledger writer"))
            .collect::<Vec<_>>()
    });
    let stored = TrustLedger::load(&ledger_path).expect("stored ledger");

    // Assert
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(stored.sequences["shared"], 7);
    assert_eq!(stored.sequences.len(), 9);
}

#[test]
fn ledger_rejects_different_bytes_that_another_host_did_not_accept() {
    // Arrange
    let directory = tempfile::tempdir().expect("ledger directory");
    let ledger_path = directory.path().join("trust-ledger.json");
    let ledger = |digest: &str| {
        let mut ledger = TrustLedger::default();
        ledger.sequences.insert("stable".into(), 4);
        ledger
            .sequence_digests
            .insert("stable".into(), digest.into());
        ledger
    };
    ledger("first").persist(&ledger_path).expect("first ledger");

    // Act
    let result = ledger("second").persist(&ledger_path);
    let stored = TrustLedger::load(&ledger_path).expect("stored ledger");

    // Assert
    assert!(matches!(
        result,
        Err(PluginError::SequenceConflict { sequence: 4 })
    ));
    assert_eq!(stored.sequence_digests["stable"], "first");
}

#[test]
fn simultaneous_installs_of_one_package_all_succeed() {
    // Arrange
    let directory = tempfile::tempdir().expect("install root");
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    let start = Barrier::new(8);

    // Act
    let results = scope(|threads| {
        (0..8)
            .map(|_| {
                threads.spawn(|| {
                    start.wait();
                    PluginInstaller::new(directory.path()).install_manifest(&package, &files)
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|install| install.join().expect("installer"))
            .collect::<Vec<_>>()
    });

    // Assert
    assert!(results.iter().all(Result::is_ok), "{results:?}");
}

#[test]
fn interrupted_ledger_write_keeps_the_previous_ledger_intact() {
    // Arrange
    let directory = tempfile::tempdir().expect("ledger directory");
    let ledger_path = directory.path().join("trust-ledger.json");
    let mut previous = TrustLedger::default();
    previous.sequences.insert("stable".into(), 9);
    previous.persist(&ledger_path).expect("initial ledger");
    let previous_bytes = fs::read(&ledger_path).expect("initial bytes");
    let mut next = previous.clone();
    next.sequences.insert("stable".into(), 10);

    // Act
    let result = next.persist_with_rename(&ledger_path, |_temporary, _destination| {
        Err(IoError::other("simulated interrupted rename"))
    });
    let preserved_bytes = fs::read(&ledger_path).expect("preserved bytes");
    let preserved = TrustLedger::load(&ledger_path).expect("preserved ledger");

    // Assert
    assert!(result.is_err());
    assert_eq!(preserved_bytes, previous_bytes);
    assert_eq!(preserved.sequences.get("stable"), Some(&9));
}

#[test]
fn first_party_roots_fail_closed_when_a_bundle_is_unconfigured() {
    // Arrange
    let empty_bundle = r#"{"roots":[],"releaseKeys":[]}"#;

    // Act
    let error = TrustRoot::configured_first_party_roots(empty_bundle)
        .expect_err("empty first-party trust must fail closed");

    // Assert
    assert!(matches!(error, PluginError::FirstPartyTrustUnavailable));
    assert_eq!(error.code(), Some("PLUGIN_TRUST_UNAVAILABLE"));
    assert_eq!(error.classification(), Some("unavailable"));
    assert!(error.is_terminal());
}

#[test]
fn embedded_first_party_bundle_loads_its_root_certified_release_key() {
    // Arrange

    // Act
    let roots = TrustRoot::first_party_roots().expect("embedded production trust bundle");

    // Assert
    assert_eq!(roots.len(), 3);
    assert_eq!(roots[0].id, "flektor-root-2026");
    assert_eq!(roots[1].id, "flektor-recovery-root-2026");
    assert_eq!(roots[2].id, "flektor-release-2026");
    assert!(roots.iter().all(|root| root.public_key.len() == 32));
}

#[test]
fn delegated_release_key_requires_a_valid_offline_root_certificate() {
    // Arrange
    let document = first_party_bundle_with_release_key();

    // Act
    let roots = TrustRoot::from_first_party_document(&document.to_string())
        .expect("root-certified release key");

    // Assert
    assert_eq!(roots.len(), 2);
    assert_eq!(roots[1].id, "release-ci");
    assert_eq!(roots[1].status, RootStatus::Active);
    assert_eq!(roots[1].public_key.len(), 32);
    assert_eq!(roots[1].not_after, roots[0].not_after);
}

#[test]
fn delegated_release_key_rejects_a_tampered_certificate() {
    // Arrange
    let mut document = first_party_bundle_with_release_key();
    document["releaseKeys"][0]["signature"] = STANDARD.encode([0; 64]).into();

    // Act
    let result = TrustRoot::from_first_party_document(&document.to_string());

    // Assert
    assert!(result.is_err());
}

fn first_party_bundle_with_release_key() -> serde_json::Value {
    let root_pkcs8 = SignatureEd25519KeyPair::generate_pkcs8(&RandSystemRandom::new())
        .expect("root key generation");
    let root_key =
        SignatureEd25519KeyPair::from_pkcs8(root_pkcs8.as_ref()).expect("root key parsing");
    let release_pkcs8 = SignatureEd25519KeyPair::generate_pkcs8(&RandSystemRandom::new())
        .expect("release key generation");
    let release_key =
        SignatureEd25519KeyPair::from_pkcs8(release_pkcs8.as_ref()).expect("release key parsing");
    let not_after = Utc::now() + chrono::Duration::days(365);
    let release_public_key = release_key.public_key().as_ref();
    let payload = TrustRoot::release_key_certificate_payload(
        "offline-root",
        "release-ci",
        release_public_key,
        &not_after,
    );
    let signature = root_key.sign(&payload);

    serde_json::json!({
        "roots": [{
            "id": "offline-root",
            "publicKey": STANDARD.encode(root_key.public_key().as_ref()),
            "status": "active",
            "notAfter": not_after.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        }],
        "releaseKeys": [{
            "id": "release-ci",
            "publicKey": STANDARD.encode(release_public_key),
            "rootId": "offline-root",
            "signature": STANDARD.encode(signature.as_ref()),
            "status": "active",
            "notAfter": not_after.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        }]
    })
}

#[test]
fn rotation_end_to_end_old_and_new_keys() {
    // Arrange
    let old = IndexSigner::generate("old-root");
    let new = IndexSigner::generate("new-root");
    let mut initial_trust = PluginTrustStore::new(vec![old.trust_root(), new.trust_root()]);
    let first = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("first index");
    let mut first = first;
    first.next_roots.push(new.id.clone());
    let mut rotated = first.clone();
    rotated.sequence = 2;
    rotated.next_roots.clear();
    let old_signed = old.sign(&first);
    let new_signed = new.sign(&rotated);
    let mut retired = rotated.clone();
    retired.sequence = 3;
    let retired_signature = old.sign(&retired);

    // Act
    let first_verified = initial_trust
        .verify_index("stable", &old_signed.0, &old_signed.1)
        .expect("old root remains valid during rotation");
    let mut updated_trust = PluginTrustStore::new(vec![old.trust_root(), new.trust_root()]);
    updated_trust
        .restore_accepted_sequence("stable", 1)
        .expect("restore sequence after SDK update");
    let rotated_verified = updated_trust
        .verify_index("stable", &new_signed.0, &new_signed.1)
        .expect("new root is accepted");
    let mut retired_trust = PluginTrustStore::new(vec![new.trust_root()]);
    retired_trust
        .restore_accepted_sequence("stable", 2)
        .expect("restore sequence after old root retirement");
    let removed_root =
        retired_trust.verify_index("stable", &retired_signature.0, &retired_signature.1);

    // Assert
    assert_eq!(first_verified.signed_by(), "old-root");
    assert_eq!(rotated_verified.signed_by(), "new-root");
    assert!(matches!(removed_root, Err(PluginError::Signature)));
}

#[test]
fn emergency_revocation_end_to_end() {
    // Arrange
    let healthy = IndexSigner::generate("healthy-root");
    let compromised = IndexSigner::generate("compromised-root");
    let mut trust = PluginTrustStore::new(vec![healthy.trust_root(), compromised.trust_root()]);
    let mut revocation = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        Vec::new(),
    )
    .expect("revocation index");
    revocation.revoked_roots.push(compromised.id.clone());
    let signed_revocation = healthy.sign(&revocation);
    let mut subsequent = revocation.clone();
    subsequent.sequence = 2;
    subsequent.revoked_roots.clear();
    let compromised_index = compromised.sign(&subsequent);

    // Act
    let accepted = trust.verify_index("stable", &signed_revocation.0, &signed_revocation.1);
    let rejected = trust.verify_index("stable", &compromised_index.0, &compromised_index.1);

    // Assert
    assert!(accepted.is_ok());
    assert!(matches!(rejected, Err(PluginError::RootRevoked)));
}

#[test]
fn installing_the_same_package_from_another_registry_fails_with_registry_conflict() {
    // Arrange
    let directory = tempfile::tempdir().expect("plugin directory");
    let installer = PluginInstaller::new(directory.path());
    let files = BTreeMap::from([("bin/operator".into(), b"operator".to_vec())]);
    let package = manifest("demo", &files);
    installer
        .install_manifest_from_registry(&package, &files, "registry-a", "sha256:archive")
        .expect("first registry install");

    // Act
    let restarted_installer = PluginInstaller::new(directory.path());
    let result = restarted_installer.install_manifest_from_registry(
        &package,
        &files,
        "registry-b",
        "sha256:archive",
    );

    // Assert
    assert!(matches!(
        result,
        Err(PluginError::RegistryConflict {
            package_id,
            installed_from,
            requested_from,
        }) if package_id == "demo"
            && installed_from == "registry-a"
            && requested_from == "registry-b"
    ));
}

#[test]
fn duplicate_operator_kinds_are_rejected_and_shared_namespaces_are_allowed() {
    // Arrange
    let digest = format!("sha256:{}", "a".repeat(64));
    let entry = |package_id: &str, namespace: &str, kind: &str| PluginIndexEntry {
        package_id: package_id.into(),
        namespace: namespace.into(),
        version: "1.0.0".into(),
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1".into(),
        metadata: test_package_metadata(),
        artifacts: vec![PluginArtifact {
            lane: PluginArtifactLane::Wasm,
            asset_name: format!("{package_id}.tar.zst"),
            download_url: format!("https://example.invalid/{package_id}.tar.zst"),
            sha256: digest.clone(),
            compressed_size: 1,
            unpacked_size: 1,
            ..test_wasm_artifact_defaults(&digest)
        }],
        permissions_hash: test_permissions_hash(),
        operator_descriptors_digest: digest.clone(),
        operator_kinds: vec![kind.into()],
    };
    let mut duplicate_kind = PluginIndex::for_registry(
        "stable",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + chrono::Duration::hours(1),
        vec![
            entry("first", "first.ns", "FIRST.NS:RUN"),
            entry("second", "second.ns", "SECOND.NS:OTHER"),
        ],
    )
    .expect("index construction");
    let mut duplicate_namespace = duplicate_kind.clone();
    duplicate_kind.packages[1].namespace = "first.ns".into();
    duplicate_kind.packages[1].operator_kinds = vec!["FIRST.NS:RUN".into()];
    duplicate_namespace.packages[1].namespace = "first.ns".into();
    duplicate_namespace.packages[1].operator_kinds = vec!["FIRST.NS:OTHER".into()];

    // Act
    let kind_result = duplicate_kind.validate();
    let namespace_result = duplicate_namespace.validate();

    // Assert
    assert!(matches!(
        kind_result,
        Err(PluginError::Invalid(message)) if message.contains("operator kind")
    ));
    assert!(namespace_result.is_ok());
}

#[test]
fn consent_by_hash_reused_interactive_and_invalidation_on_hash_or_major_change() {
    // Arrange
    let digest = |value: char| format!("sha256:{}", value.to_string().repeat(64));
    let permissions_for = |value: char| PluginPermissions {
        network: vec![value.to_string()],
        ..PluginPermissions::default()
    };
    let permissions_hash_for = |value: char| permissions_for(value).normalized_hash().unwrap();
    let entry = |version: &str, permission_value: char| {
        let permissions = permissions_for(permission_value);
        PluginIndexEntry {
            package_id: "demo".into(),
            namespace: "demo.ns".into(),
            version: version.into(),
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1".into(),
            metadata: test_package_metadata(),
            artifacts: vec![PluginArtifact {
                lane: PluginArtifactLane::Wasm,
                asset_name: "demo.tar.zst".into(),
                download_url: "https://example.invalid/demo.tar.zst".into(),
                sha256: digest('c'),
                compressed_size: 1,
                unpacked_size: 1,
                permissions: permissions.clone(),
                ..test_wasm_artifact_defaults(&digest('d'))
            }],
            permissions_hash: permissions.normalized_hash().unwrap(),
            operator_descriptors_digest: digest('d'),
            operator_kinds: Vec::new(),
        }
    };
    let service = |package: PluginIndexEntry| {
        let index = PluginIndex::for_registry(
            "stable",
            "1.0.0",
            "test-revision",
            Utc::now(),
            Utc::now() + chrono::Duration::hours(1),
            vec![package],
        )
        .expect("valid consent index");
        PluginRegistryService::from_verified_index(
            VerifiedPluginIndex::from_test_index(index),
            "x86_64-unknown-linux-gnu",
            "1.0.0",
            "1.0.0",
        )
        .expect("valid consent registry")
    };
    let accepted_hash = permissions_hash_for('a');
    let old_package = entry("1.0.0", 'a');
    let old_consent = PluginConsent::approved_for_registry(
        PluginConsentKey::for_index(&old_package).expect("old consent key"),
        "stable",
    )
    .expect("old consent");

    // Act
    let mut accepted_registry = service(old_package);
    let accepted_plan = accepted_registry
        .plan_install(InstallRequest {
            package: PackageSelector::parse("demo").expect("selector"),
            mode: RegistryMode::Online,
            accepted_permissions_hash: Some(accepted_hash.clone()),
        })
        .expect("accepted hash plan");
    let accepted_disposition = accepted_plan.consent.clone();
    let persisted = accepted_plan.confirm().expect("hash accepted");
    accepted_registry.replace_consents([persisted
        .consent_to_persist()
        .expect("persisted consent")
        .clone()]);
    let reused = accepted_registry
        .plan_install(InstallRequest {
            package: PackageSelector::parse("demo").expect("selector"),
            mode: RegistryMode::Online,
            accepted_permissions_hash: None,
        })
        .expect("reused consent plan")
        .consent;
    let interactive = service(entry("1.0.0", 'a'))
        .plan_install(InstallRequest {
            package: PackageSelector::parse("demo").expect("selector"),
            mode: RegistryMode::Online,
            accepted_permissions_hash: None,
        })
        .expect("interactive plan")
        .consent;
    let changed_permissions_hash = permissions_hash_for('b');
    let mut changed_hash_registry = service(entry("1.0.0", 'b'));
    changed_hash_registry.replace_consents([old_consent.clone()]);
    let changed_hash = changed_hash_registry
        .plan_install(InstallRequest {
            package: PackageSelector::parse("demo").expect("selector"),
            mode: RegistryMode::Online,
            accepted_permissions_hash: Some(changed_permissions_hash),
        })
        .expect("changed hash plan")
        .consent;
    let mut changed_major_registry = service(entry("2.0.0", 'a'));
    changed_major_registry.replace_consents([old_consent]);
    let changed_major = changed_major_registry
        .plan_install(InstallRequest {
            package: PackageSelector::parse("demo").expect("selector"),
            mode: RegistryMode::Online,
            accepted_permissions_hash: Some(accepted_hash),
        })
        .expect("changed major plan")
        .consent;

    // Assert
    assert_eq!(accepted_disposition, ConsentDisposition::AcceptedByHash);
    assert_eq!(reused, ConsentDisposition::Reused);
    assert_eq!(
        interactive,
        ConsentDisposition::RequiresInteractiveConfirmation
    );
    assert_eq!(changed_hash, ConsentDisposition::AcceptedByHash);
    assert_eq!(changed_major, ConsentDisposition::AcceptedByHash);
}
