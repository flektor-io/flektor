#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use ring::rand::SystemRandom as RandSystemRandom;
use std::collections::BTreeMap;
use std::env::consts::ARCH as EnvConstsARCH;
use std::fs::create_dir_all as FsCreateDirAll;
use std::fs::read as FsRead;
use std::fs::read_dir as FsReadDir;
use std::fs::write as FsWrite;
use std::io::{Cursor, Write};
use std::path::PathBuf;
use std::time::Duration as TimeDuration;
use zstd::stream::encode_all as StreamEncodeAll;

use chrono::{Duration as ChronoDuration, Utc};
use flektor_host::plugin_host::{
    PluginConfig, PluginLifecycleStatus, PluginProcessSupervisor, SupervisorConfig,
};
use flektor_host::plugin_manager::{
    ConsentDisclosure, NativePluginPackageInput, PluginArtifact, PluginArtifactLane,
    PluginArtifactMode, PluginConsent, PluginConsentKey, PluginIndex, PluginIndexEntry,
    PluginInstaller, PluginPackageManifest, PluginPackageMetadata, PluginPackageType,
    PluginPermissions, PluginProvenance, PluginTrustStore, RootStatus, TrustRoot,
    VerifiedPluginIndex,
};
use flektor_plugin_sdk::{ComponentExecutionPolicy, DescriptorDigest};
use ring::signature::{Ed25519KeyPair, KeyPair};
use sha2::{Digest, Sha256};

const REGISTRY_ID: &str = "trusted-sidecar-test-registry";
const ASSET_NAME: &str = "trusted-sidecar.tar.zst";
const PACKAGE_ID: &str = "test.trusted-sidecar";
const EXECUTABLE: &str = "bin/sidecar.exe";

struct SignedSidecarFixture {
    index: VerifiedPluginIndex,
    archive: Vec<u8>,
    consent: PluginConsent,
}

fn signed_sidecar_fixture() -> SignedSidecarFixture {
    let target_triple = current_target_triple();
    let executable_path = PathBuf::from(env!("CARGO_BIN_EXE_trusted_sidecar_fixture"));
    let (manifest, files) =
        PluginPackageManifest::native_from_executable(NativePluginPackageInput {
            package_id: PACKAGE_ID.into(),
            version: "1.0.0".into(),
            target_triple: target_triple.clone(),
            executable: EXECUTABLE.into(),
            executable_path,
            execution_profile: ComponentExecutionPolicy::TrustedNative,
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1".into(),
            permissions: PluginPermissions::default(),
            capabilities: Default::default(),
            operators: Vec::new(),
            provenance: PluginProvenance::new(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "https://github.com/flektor-io/flektor",
                "trusted-sidecar-test-fixture",
            )
            .expect("fixture provenance"),
        })
        .expect("native fixture manifest");
    let archive = package_archive(&manifest, &files);
    let manifest_bytes = serde_json::to_vec(&manifest).expect("manifest JSON");
    let artifact = PluginArtifact {
        lane: PluginArtifactLane::Native,
        profile: ComponentExecutionPolicy::TrustedNative,
        mode: PluginArtifactMode::Sidecar,
        target_triple: Some(target_triple.clone()),
        executable_path: manifest.executable.clone(),
        executable_sha256: manifest.files[EXECUTABLE].clone(),
        asset_name: ASSET_NAME.into(),
        download_url: format!("https://example.invalid/{ASSET_NAME}"),
        mirror_urls: Vec::new(),
        sha256: format!("sha256:{}", hex::encode(Sha256::digest(&archive))),
        compressed_size: archive.len() as u64,
        unpacked_size: manifest_bytes.len() as u64
            + files
                .values()
                .map(|contents| contents.len() as u64)
                .sum::<u64>(),
        capabilities: Vec::new(),
        permissions: PluginPermissions::default(),
        operator_descriptors_digest: DescriptorDigest::from_descriptors(&manifest.operators)
            .expect("descriptor digest")
            .as_str()
            .into(),
    };
    let entry = PluginIndexEntry {
        namespace: "test.components".into(),
        package_id: PACKAGE_ID.into(),
        version: "1.0.0".into(),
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
        operator_descriptors_digest: DescriptorDigest::from_descriptors(&manifest.operators)
            .expect("descriptor digest")
            .as_str()
            .into(),
        operator_kinds: Vec::new(),
    };
    let consent_key = PluginConsentKey::for_index(&entry).expect("fixture consent key");
    let now = Utc::now();
    let index = PluginIndex::for_registry(
        REGISTRY_ID,
        "1.0.0",
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        now,
        now + ChronoDuration::hours(1),
        vec![entry],
    )
    .expect("fixture index");
    let signed_index = serde_json::to_vec(&index).expect("serialized index");
    let key_pkcs8 =
        Ed25519KeyPair::generate_pkcs8(&RandSystemRandom::new()).expect("fixture signing key");
    let signer = Ed25519KeyPair::from_pkcs8(key_pkcs8.as_ref()).expect("fixture signer");
    let signature = signer.sign(&signed_index);
    let root = TrustRoot {
        id: "trusted-sidecar-fixture-root".into(),
        public_key: signer.public_key().as_ref().to_vec(),
        status: RootStatus::Active,
        not_after: None,
    };
    let index = PluginTrustStore::new(vec![root])
        .verify_index(REGISTRY_ID, &signed_index, signature.as_ref())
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
                if path.as_str() == EXECUTABLE {
                    0o755
                } else {
                    0o644
                },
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
    return format!("{}-unknown-linux-gnu", std::env::consts::ARCH);
    #[cfg(all(target_os = "linux", target_env = "musl"))]
    return format!("{}-unknown-linux-musl", std::env::consts::ARCH);
    #[cfg(target_os = "macos")]
    return format!("{}-apple-darwin", EnvConstsARCH);
    #[cfg(all(target_os = "windows", target_env = "msvc"))]
    return format!("{}-pc-windows-msvc", std::env::consts::ARCH);
    #[cfg(all(target_os = "windows", target_env = "gnu"))]
    return format!("{}-pc-windows-gnu", std::env::consts::ARCH);
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    format!("{}-unknown", std::env::consts::ARCH)
}

#[tokio::test]
async fn signed_trusted_native_fixture_launches_and_closes_without_deleting_cached_files() {
    // Arrange
    let fixture = signed_sidecar_fixture();
    let temporary = tempfile::tempdir().expect("temporary root");
    let cache_root = temporary.path().join("cache");
    let working_root = temporary.path().join("host-work");
    FsCreateDirAll(&working_root).expect("working root");
    let preserved = working_root.join("host-owned-data");
    FsWrite(&preserved, b"preserve").expect("preserved data");
    let installer = PluginInstaller::new(&cache_root);
    let (installed_root, verified_install) = installer
        .install_verified_indexed_tar_zst_with_trust(
            &fixture.index,
            ASSET_NAME,
            &fixture.archive,
            &fixture.consent,
        )
        .expect("signed package installation and consent");
    let executable = installed_root.join(EXECUTABLE);
    let mut config = PluginConfig::new(PACKAGE_ID, executable.clone())
        .with_verified_install(verified_install)
        .expect("manager proof binds the executable")
        .with_execution_policy(ComponentExecutionPolicy::TrustedNative);
    config.working_directory = Some(working_root.clone());
    config
        .environment
        .insert("FLEKTOR_TRUSTED_SIDECAR".into(), "1".into());
    let supervisor = PluginProcessSupervisor::new(
        SupervisorConfig {
            plugins: vec![config],
        },
        [executable.clone()],
    )
    .expect("trusted native supervisor");

    // Act
    let started = supervisor.start().await;
    let status_while_running = supervisor.status(PACKAGE_ID).await;
    let stopped = supervisor.stop(TimeDuration::from_secs(1)).await;
    let status_after_stop = supervisor.status(PACKAGE_ID).await;
    let cached_executable_remains = executable.is_file();
    let preserved_contents = FsRead(&preserved).expect("host-owned data remains");
    let working_entries = FsReadDir(&working_root)
        .expect("working root remains")
        .count();

    // Assert
    assert!(started.is_ok(), "signed fixture launch failed: {started:?}");
    assert_eq!(status_while_running.state, PluginLifecycleStatus::Starting);
    assert!(stopped.is_ok(), "fixture shutdown failed: {stopped:?}");
    assert_eq!(status_after_stop.state, PluginLifecycleStatus::Stopped);
    assert!(cached_executable_remains);
    assert_eq!(preserved_contents, b"preserve");
    assert_eq!(working_entries, 1);
}

#[tokio::test]
async fn tampered_signed_fixture_is_rejected_before_installation() {
    // Arrange
    let fixture = signed_sidecar_fixture();
    let temporary = tempfile::tempdir().expect("temporary root");
    let mut altered_archive = fixture.archive.clone();
    altered_archive[0] ^= 1;
    let installer = PluginInstaller::new(temporary.path());

    // Act
    let result = installer.install_verified_indexed_tar_zst_with_trust(
        &fixture.index,
        ASSET_NAME,
        &altered_archive,
        &fixture.consent,
    );
    let package_directory_exists = temporary.path().join(PACKAGE_ID).exists();

    // Assert
    assert!(result.is_err());
    assert!(!package_directory_exists);
}
