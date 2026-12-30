use super::{ComponentResolveError, ComponentResolver, reference};
use crate::plugin_manager::{
    ComponentExecutionPolicy, ComponentPackageRequest, ComponentProject,
    ComponentProjectPermissions, PluginAdapterServiceDescriptor, PluginArtifact,
    PluginArtifactLane, PluginArtifactMode, PluginConsentStore, PluginDependency, PluginError,
    PluginIndex, PluginIndexEntry, PluginPackageMetadata, PluginPackageType, PluginPermissions,
    PluginProvenance, PluginTrustStore, RootStatus, TrustRoot, VerifiedPluginIndex,
};
use chrono::{Duration, Utc};
use ring::rand::SystemRandom as RandSystemRandom;
use ring::signature::Ed25519KeyPair as SignatureEd25519KeyPair;
use ring::signature::KeyPair;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tempfile::tempdir;

const TARGET: &str = "x86_64-unknown-linux-gnu";
const WINDOWS_TARGET: &str = "x86_64-pc-windows-msvc";

fn digest() -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(b"component bytes")))
}

fn component_project() -> ComponentProject {
    ComponentProject::parse_json(
        r#"{
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [
                {"id": "demo.connector", "version": "^1.0.0"},
                {"id": "demo.library", "version": "<1.5.0"}
            ],
            "executionPolicy": "trusted-native",
            "permissions": {}
        }"#,
    )
    .expect("valid component project")
}

fn package_entry(
    package_id: &str,
    version: &str,
    dependencies: Vec<PluginDependency>,
) -> PluginIndexEntry {
    let artifact_digest = digest();
    let permissions = PluginPermissions::default();
    PluginIndexEntry {
        package_id: package_id.into(),
        namespace: package_id.replace('.', "_"),
        version: version.into(),
        engine_compatibility: "^1.0.0".into(),
        protocol_compatibility: "^1.0.0".into(),
        metadata: PluginPackageMetadata {
            package_type: PluginPackageType::Connector,
            license: "MIT".into(),
            provenance: PluginProvenance::new(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "https://github.com/flektor-io/flektor",
                "flektor-test-builder/1",
            )
            .expect("valid test provenance"),
            contract_compatibility: "^1.0.0".into(),
            abi_compatibility: "^1.0.0".into(),
            dependencies,
            adapter_descriptor: None,
        },
        artifacts: vec![PluginArtifact {
            lane: PluginArtifactLane::Native,
            profile: ComponentExecutionPolicy::TrustedNative,
            mode: PluginArtifactMode::Sidecar,
            target_triple: Some(TARGET.into()),
            executable_path: "bin/operator".into(),
            executable_sha256: artifact_digest.clone(),
            asset_name: format!("{package_id}-{version}.tar.zst"),
            download_url: format!("https://packages.example/{package_id}-{version}.tar.zst"),
            mirror_urls: Vec::new(),
            sha256: artifact_digest.clone(),
            compressed_size: 16,
            unpacked_size: 32,
            capabilities: Vec::new(),
            permissions,
            operator_descriptors_digest: artifact_digest,
        }],
        permissions_hash: PluginPermissions::default()
            .normalized_hash()
            .expect("permissions digest"),
        operator_descriptors_digest: digest(),
        operator_kinds: Vec::new(),
    }
}

fn verified_index() -> VerifiedPluginIndex {
    verified_index_with_adapter(
        PluginPackageType::Adapter,
        vec!["ExecutionAuthority".into(), "InternalQueue".into()],
    )
}

fn verified_index_with_adapter(
    package_type: PluginPackageType,
    authorities: Vec<String>,
) -> VerifiedPluginIndex {
    verified_index_with_targets(package_type, authorities, &[TARGET])
}

fn verified_index_with_targets(
    package_type: PluginPackageType,
    authorities: Vec<String>,
    targets: &[&str],
) -> VerifiedPluginIndex {
    let connector = package_entry(
        "demo.connector",
        "1.0.0",
        vec![PluginDependency {
            package_id: "demo.library".into(),
            version_compatibility: "^1.0.0".into(),
        }],
    );
    let library_latest = package_entry("demo.library", "1.9.0", Vec::new());
    let library_compatible = package_entry("demo.library", "1.4.0", Vec::new());
    let mut adapter = package_entry("demo.adapter", "1.0.0", Vec::new());
    adapter.metadata.package_type = package_type;
    if package_type == PluginPackageType::Adapter {
        adapter.metadata.adapter_descriptor = Some(PluginAdapterServiceDescriptor {
            ports: vec![
                "executionStore".into(),
                "stateStore".into(),
                "jobQueue".into(),
                "jobConsumer".into(),
            ],
            authorities,
            atomic_groups: vec![vec!["executionStore".into(), "stateStore".into()]],
            contract_version: 1,
            schema_version: 1,
            capabilities: Vec::new(),
            limits: BTreeMap::new(),
            dependencies: Vec::new(),
        });
    }
    let mut entries = vec![connector, library_latest, library_compatible, adapter];
    for entry in &mut entries {
        let artifact = entry.artifacts[0].clone();
        for target in targets.iter().skip(1) {
            let mut target_artifact = artifact.clone();
            target_artifact.target_triple = Some((*target).into());
            target_artifact.asset_name = format!(
                "{}-{}-{}.tar.zst",
                entry.package_id,
                entry.version,
                target.replace('-', "_")
            );
            target_artifact.download_url = format!(
                "https://packages.example/{}-{}-{}.tar.zst",
                entry.package_id,
                entry.version,
                target.replace('-', "_")
            );
            entry.artifacts.push(target_artifact);
        }
    }
    let index = PluginIndex::for_registry(
        "official",
        "v1.0.0",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        Utc::now(),
        Utc::now() + Duration::hours(1),
        entries,
    )
    .expect("valid signed index contents");
    let bytes = serde_json::to_vec(&index).expect("serialized index");
    let key_pkcs8 = SignatureEd25519KeyPair::generate_pkcs8(&RandSystemRandom::new())
        .expect("generated signing key");
    let key_pair =
        SignatureEd25519KeyPair::from_pkcs8(key_pkcs8.as_ref()).expect("parsed signing key");
    let signature = key_pair.sign(&bytes);
    let trust_root = TrustRoot {
        id: "test-root".into(),
        public_key: key_pair.public_key().as_ref().to_vec(),
        status: RootStatus::Active,
        not_after: None,
    };
    PluginTrustStore::new(vec![trust_root])
        .verify_index("official", &bytes, signature.as_ref())
        .expect("index signature and metadata verify")
}

#[test]
fn resolver_matches_baseline_for_generated_multitarget_projects() {
    // Arrange
    let directory = tempdir().expect("temporary consent store");
    let consent_store = PluginConsentStore::new(directory.path());
    let index = verified_index_with_targets(
        PluginPackageType::Adapter,
        vec!["ExecutionAuthority".into(), "InternalQueue".into()],
        &[TARGET, WINDOWS_TARGET],
    );
    let indexes = [index];
    let targets = [TARGET.to_owned(), WINDOWS_TARGET.to_owned()];
    let connector_requirements = ["^1.0.0", "=1.0.0", "~1.0.0", ">=1.0.0, <2.0.0", "=9.9.9"];
    let library_requirements = ["<1.5.0", "^1.0.0", ">=1.4.0, <2.0.0", "=1.4.0", "=9.9.9"];

    // Act and assert
    for case in 0..50 {
        let mut project = component_project();
        project.packages[0].version = connector_requirements[case % 5].into();
        project.packages[1].version = library_requirements[(case / 5) % 5].into();
        let expected = reference::ComponentResolver::resolve(
            &project,
            &targets,
            &indexes,
            &consent_store,
            "1.0.0",
            "1.0.0",
        );
        let actual = ComponentResolver::resolve(
            &project,
            &targets,
            &indexes,
            &consent_store,
            "1.0.0",
            "1.0.0",
        );
        match (expected, actual) {
            (Ok(expected), Ok(actual)) => {
                assert_eq!(
                    serde_json::to_vec(&expected.lock).expect("reference lock bytes"),
                    serde_json::to_vec(&actual.lock).expect("optimized lock bytes"),
                    "lock changed for generated project {case}"
                );
                assert_eq!(
                    expected.consent_requests.len(),
                    actual.consent_requests.len(),
                    "consent request count changed for generated project {case}"
                );
                for (expected, actual) in expected
                    .consent_requests
                    .iter()
                    .zip(&actual.consent_requests)
                {
                    assert_eq!(expected.registry, actual.registry);
                    assert_eq!(expected.key, actual.key);
                    assert_eq!(expected.grants_digest, actual.grants_digest);
                    assert_eq!(expected.consent_ref, actual.consent_ref);
                    assert_eq!(expected.package_id, actual.package_id);
                    assert_eq!(expected.version, actual.version);
                    assert_eq!(expected.target, actual.target);
                    assert_eq!(
                        serde_json::to_value(&expected.permissions)
                            .expect("reference permissions serialize"),
                        serde_json::to_value(&actual.permissions)
                            .expect("optimized permissions serialize"),
                        "permissions changed for generated project {case}"
                    );
                }
            }
            (Err(expected), Err(actual)) => assert_eq!(
                format!("{expected:?}"),
                format!("{actual:?}"),
                "resolution error changed for generated project {case}"
            ),
            (expected, actual) => panic!(
                "resolver result changed for generated project {case}: reference={expected:?}, optimized={actual:?}"
            ),
        }
    }
}

fn adapter_project() -> ComponentProject {
    ComponentProject::parse_json(
        r#"{
            "schemaVersion": 1,
            "runtime": {"version": "1.0.0", "profile": "runtime"},
            "packages": [],
            "executionPolicy": "trusted-native",
            "permissions": {},
            "hostProfile": {"id": "durable-production", "version": 1},
            "adapters": [{
                "instance": "postgresql",
                "bindings": ["ExecutionAuthority", "InternalQueue"],
                "package": {"id": "demo.adapter", "version": "^1.0.0"}
            }]
        }"#,
    )
    .expect("valid adapter project")
}

#[test]
fn resolver_rejects_candidate_engine_before_required_major_version() {
    // Arrange
    let directory = tempdir().expect("temporary consent store");
    let project = component_project();
    let index = verified_index();
    let consent_store = PluginConsentStore::new(directory.path());

    // Act
    let result = ComponentResolver::resolve(
        &project,
        &[TARGET.into()],
        &[index],
        &consent_store,
        "0.1.0",
        "1.0.0",
    );

    // Assert
    assert!(matches!(
        result,
        Err(PluginError::PackageUnavailable { .. })
    ));
}

#[test]
fn resolver_selects_a_version_satisfying_all_transitive_constraints() {
    // Arrange
    let directory = tempdir().expect("temporary consent store");
    let project = component_project();
    let index = verified_index();
    let consent_store = PluginConsentStore::new(directory.path());

    // Act
    let resolution = ComponentResolver::resolve(
        &project,
        &[TARGET.into()],
        &[index],
        &consent_store,
        "1.0.0",
        "1.0.0",
    )
    .expect("component resolution");

    // Assert
    let library = resolution
        .lock
        .packages
        .iter()
        .find(|package| package.id == "demo.library")
        .expect("transitive and direct dependency is locked");
    assert_eq!(library.version, "1.4.0");
    assert_eq!(resolution.lock.packages.len(), 2);
    assert_eq!(resolution.consent_requests.len(), 2);
    assert!(
        resolution
            .consent_requests
            .iter()
            .all(|request| request.target == TARGET)
    );
    for request in &resolution.consent_requests {
        let consent = request.approve().expect("scoped package consent");
        consent_store.save(&consent).expect("persist consent");
    }
    assert!(
        resolution
            .lock
            .validate_against(&project, &consent_store)
            .is_ok()
    );
}

#[test]
fn resolver_rejects_artifact_permissions_missing_from_project_grants() {
    // Arrange
    let directory = tempdir().expect("temporary consent store");
    let mut project = component_project();
    project.packages = vec![ComponentPackageRequest {
        id: "demo.connector".into(),
        version: "^1.0.0".into(),
        registry: None,
        config: BTreeMap::new(),
        secret_refs: BTreeMap::new(),
    }];
    project.permissions = ComponentProjectPermissions::default();
    let base_index = verified_index();
    let mut signed_index = base_index.index().clone();
    let artifact = &mut signed_index.packages[0].artifacts[0];
    artifact.permissions.network = vec!["api.example".into()];
    signed_index.packages[0].permissions_hash = artifact
        .permissions
        .normalized_hash()
        .expect("updated artifact permission digest");
    signed_index.packages[0].artifacts[0].operator_descriptors_digest = digest();
    signed_index.packages[0].operator_descriptors_digest = digest();
    let bytes = serde_json::to_vec(&signed_index).expect("serialized index");
    let key_pkcs8 = SignatureEd25519KeyPair::generate_pkcs8(&RandSystemRandom::new())
        .expect("generated signing key");
    let key_pair =
        SignatureEd25519KeyPair::from_pkcs8(key_pkcs8.as_ref()).expect("parsed signing key");
    let signature = key_pair.sign(&bytes);
    let index = PluginTrustStore::new(vec![TrustRoot {
        id: "test-root".into(),
        public_key: key_pair.public_key().as_ref().to_vec(),
        status: RootStatus::Active,
        not_after: None,
    }])
    .verify_index("official", &bytes, signature.as_ref())
    .expect("signed index verifies");
    let consent_store = PluginConsentStore::new(directory.path());

    // Act
    let error = ComponentResolver::try_resolve(
        &project,
        &[TARGET.into()],
        &[index],
        &consent_store,
        "1.0.0",
        "1.0.0",
    )
    .expect_err("the project does not grant the network permission");

    // Assert
    let ComponentResolveError::MissingPermissions {
        package_id,
        missing,
        ..
    } = error
    else {
        panic!("expected the missing permissions, got {error:?}");
    };
    assert_eq!(package_id, "demo.connector");
    assert_eq!(missing.network, ["api.example"]);
    assert!(missing.secrets.is_empty() && !missing.subprocess);
}

#[test]
fn resolver_rejects_duplicate_targets_before_selecting_artifacts() {
    // Arrange
    let directory = tempdir().expect("temporary consent store");
    let project = component_project();
    let index = verified_index();
    let consent_store = PluginConsentStore::new(directory.path());

    // Act
    let result = ComponentResolver::resolve(
        &project,
        &[TARGET.into(), TARGET.into()],
        &[index],
        &consent_store,
        "1.0.0",
        "1.0.0",
    );

    // Assert
    assert!(result.is_err());
}

#[test]
fn resolver_locks_local_adapter_packages_and_checks_bound_authorities() {
    // Arrange
    let directory = tempdir().expect("temporary consent store");
    let project = adapter_project();
    let index = verified_index();
    let consent_store = PluginConsentStore::new(directory.path());

    // Act
    let resolution = ComponentResolver::resolve(
        &project,
        &[TARGET.into()],
        &[index],
        &consent_store,
        "1.0.0",
        "1.0.0",
    )
    .expect("adapter package resolution");

    // Assert
    assert_eq!(resolution.lock.packages.len(), 1);
    assert_eq!(resolution.lock.packages[0].id, "demo.adapter");
    assert_eq!(
        resolution.lock.packages[0].provider_authorities,
        ["ExecutionAuthority", "InternalQueue"]
    );
    let locked_descriptor = resolution.lock.packages[0]
        .adapter_descriptor
        .as_ref()
        .expect("signed adapter descriptor is present in the lock");
    assert_eq!(
        locked_descriptor.authorities,
        ["ExecutionAuthority", "InternalQueue"]
    );
    for request in &resolution.consent_requests {
        let consent = request.approve().expect("scoped adapter consent");
        consent_store.save(&consent).expect("persist consent");
    }
    assert!(
        resolution
            .lock
            .validate_against(&project, &consent_store)
            .is_ok()
    );
    let mut lock_without_authorities = resolution.lock.clone();
    lock_without_authorities.packages[0]
        .provider_authorities
        .clear();
    assert!(
        lock_without_authorities
            .validate_against(&project, &consent_store)
            .is_err()
    );
}

#[test]
fn resolver_rejects_local_adapter_packages_missing_bound_authorities() {
    // Arrange
    let directory = tempdir().expect("temporary consent store");
    let project = adapter_project();
    let index = verified_index_with_adapter(
        PluginPackageType::Adapter,
        vec!["ExecutionAuthority".into()],
    );
    let consent_store = PluginConsentStore::new(directory.path());

    // Act
    let result = ComponentResolver::resolve(
        &project,
        &[TARGET.into()],
        &[index],
        &consent_store,
        "1.0.0",
        "1.0.0",
    );

    // Assert
    assert!(matches!(
        result,
        Err(PluginError::Invalid(message))
            if message == "adapter package does not declare its bound authorities"
    ));
}

#[test]
fn resolver_rejects_non_adapter_package_for_local_adapter_declaration() {
    // Arrange
    let directory = tempdir().expect("temporary consent store");
    let project = adapter_project();
    let index = verified_index_with_adapter(
        PluginPackageType::Connector,
        vec!["ExecutionAuthority".into(), "InternalQueue".into()],
    );
    let consent_store = PluginConsentStore::new(directory.path());

    // Act
    let result = ComponentResolver::resolve(
        &project,
        &[TARGET.into()],
        &[index],
        &consent_store,
        "1.0.0",
        "1.0.0",
    );

    // Assert
    assert!(result.is_err());
}
