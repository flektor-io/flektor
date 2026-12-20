use super::{ComponentArtifactIdentity, ComponentCache, ComponentCacheError};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs;
use tempfile::tempdir;

fn digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

fn identity() -> ComponentArtifactIdentity {
    ComponentArtifactIdentity {
        package_id: "demo.connector".into(),
        version: "1.0.0".into(),
        target: "x86_64-unknown-linux-gnu".into(),
    }
}

fn identity_for(package_id: &str) -> ComponentArtifactIdentity {
    ComponentArtifactIdentity {
        package_id: package_id.into(),
        ..identity()
    }
}

#[test]
fn cache_stores_and_revalidates_content_addressed_artifacts() {
    // Arrange
    let directory = tempdir().expect("temporary cache root");
    let cache = ComponentCache::new(directory.path()).expect("cache");
    let bytes = b"verified archive";
    let expected_digest = digest(bytes);

    // Act
    cache
        .store_artifact(&expected_digest, bytes.len() as u64, &identity(), bytes)
        .expect("store verified archive");
    let artifact = cache
        .load_artifact(&expected_digest, bytes.len() as u64)
        .expect("load verified archive");
    let content = artifact.bytes().to_vec();
    drop(artifact);
    let records = cache.artifact_records().expect("cache records");

    // Assert
    assert_eq!(content, bytes);
    assert_eq!(records, vec![(expected_digest, identity())]);
}

#[test]
fn atomic_cache_write_replaces_an_existing_file_without_a_delete_gap() {
    // Arrange
    let directory = tempdir().expect("temporary cache root");
    let cache = ComponentCache::new(directory.path()).expect("cache");
    let path = directory.path().join("state.json");
    fs::write(&path, b"old state").expect("write old state");

    // Act
    cache
        .write_atomic(&path, b"new state")
        .expect("replace state");
    let bytes = fs::read(&path).expect("read new state");

    // Assert
    assert_eq!(bytes, b"new state");
}

#[test]
fn cache_tracks_all_package_identities_for_a_shared_artifact_digest() {
    // Arrange
    let directory = tempdir().expect("temporary cache root");
    let cache = ComponentCache::new(directory.path()).expect("cache");
    let bytes = b"shared archive";
    let expected_digest = digest(bytes);
    let first = identity_for("demo.connector-a");
    let second = identity_for("demo.connector-b");

    // Act
    cache
        .store_artifact(&expected_digest, bytes.len() as u64, &first, bytes)
        .expect("store first package identity");
    cache
        .store_artifact(&expected_digest, bytes.len() as u64, &second, bytes)
        .expect("store second package identity");
    let records = cache.artifact_records().expect("cache records");

    // Assert
    assert_eq!(
        records,
        vec![(expected_digest, first), (digest(bytes), second)]
    );
}

#[test]
fn cache_exports_trust_ledger_bytes_for_offline_bundle_reuse() {
    // Arrange
    let source_directory = tempdir().expect("source cache root");
    let bundle_directory = tempdir().expect("bundle cache root");
    let source = ComponentCache::new(source_directory.path()).expect("source cache");
    let bundle = ComponentCache::new(bundle_directory.path()).expect("bundle cache");
    let ledger_path = source.trust_ledger_path("stable");
    let ledger = serde_json::to_vec(&serde_json::json!({
        "schema": "flektor.plugin-trust-ledger/v1",
        "sequences": { "stable": 8 },
        "sequenceDigests": {},
        "revokedRoots": ["retired-root"]
    }))
    .expect("serialize trust ledger");
    fs::write(&ledger_path, &ledger).expect("write source trust ledger");

    // Act
    source
        .export_trust_ledger(&bundle, "stable")
        .expect("export trust ledger");
    let exported = fs::read(bundle.trust_ledger_path("stable")).expect("exported ledger");

    // Assert
    assert_eq!(exported, ledger);
}

#[test]
fn cache_rejects_corrupt_content_before_returning_it() {
    // Arrange
    let directory = tempdir().expect("temporary cache root");
    let cache = ComponentCache::new(directory.path()).expect("cache");
    let bytes = b"verified archive";
    let expected_digest = digest(bytes);
    cache
        .store_artifact(&expected_digest, bytes.len() as u64, &identity(), bytes)
        .expect("store verified archive");
    let path = cache.artifact_path(&expected_digest[7..]);
    fs::write(path, b"modified archive").expect("corrupt cache object");

    // Act
    let result = cache.load_artifact(&expected_digest, bytes.len() as u64);

    // Assert
    assert!(matches!(result, Err(ComponentCacheError::Integrity)));
}

#[test]
fn cache_gc_keeps_locked_and_durably_pinned_artifacts() {
    // Arrange
    let directory = tempdir().expect("temporary cache root");
    let cache = ComponentCache::new(directory.path()).expect("cache");
    let bytes = b"verified archive";
    let expected_digest = digest(bytes);
    cache
        .store_artifact(&expected_digest, bytes.len() as u64, &identity(), bytes)
        .expect("store verified archive");
    let retained = BTreeSet::new();
    let durably_pinned = BTreeSet::from([expected_digest.clone()]);

    // Act
    let removed = cache
        .garbage_collect(&retained, &durably_pinned)
        .expect("collect unreferenced artifacts");
    let artifact = cache
        .load_artifact(&expected_digest, bytes.len() as u64)
        .expect("pinned artifact remains");

    // Assert
    assert!(removed.is_empty());
    assert_eq!(artifact.bytes(), bytes);
}

#[test]
fn cache_gc_does_not_remove_artifacts_held_by_a_live_lease() {
    // Arrange
    let directory = tempdir().expect("temporary cache root");
    let cache = ComponentCache::new(directory.path()).expect("cache");
    let bytes = b"verified archive";
    let expected_digest = digest(bytes);
    cache
        .store_artifact(&expected_digest, bytes.len() as u64, &identity(), bytes)
        .expect("store verified archive");
    let lease = cache
        .load_artifact(&expected_digest, bytes.len() as u64)
        .expect("lease verified archive");

    // Act
    let removed = cache
        .garbage_collect(&BTreeSet::new(), &BTreeSet::new())
        .expect("collect unreferenced artifacts");

    // Assert
    assert!(removed.is_empty());
    assert_eq!(lease.bytes(), bytes);
}
