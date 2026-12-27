//! Integrity of the frozen baseline manifest.

use std::fs;

use tempfile::tempdir;

use crate::baseline::{BaselineDir, BaselineManifest, Fixture, ManifestMismatch};

#[tokio::test]
async fn compat_manifest_lists_every_fixture_with_a_matching_hash() {
    // Arrange
    let dir = BaselineDir::frozen();
    let manifest = dir.read_manifest().unwrap();

    // Act
    let mismatches = manifest.verify(&dir).unwrap();

    // Assert
    assert_eq!(manifest.fixtures.len(), Fixture::ALL.len());
    assert!(mismatches.is_empty(), "baseline drifted: {mismatches:?}");
}

#[tokio::test]
async fn compat_manifest_detects_modified_fixture() {
    // Arrange
    let scratch = tempdir().unwrap();
    let copy = BaselineDir::frozen().copy_to(scratch.path()).unwrap();
    let manifest = copy.read_manifest().unwrap();
    let mut bytes = copy.read_bytes(Fixture::Wit).unwrap();
    bytes.extend_from_slice(b"\n// tampered\n");
    copy.write(Fixture::Wit, &bytes).unwrap();

    // Act
    let mismatches = manifest.verify(&copy).unwrap();

    // Assert
    assert_eq!(
        mismatches,
        [ManifestMismatch::Modified {
            path: Fixture::Wit.relative_path().to_owned()
        }]
    );
}

#[tokio::test]
async fn compat_manifest_detects_missing_and_unlisted_fixtures() {
    // Arrange
    let scratch = tempdir().unwrap();
    let copy = BaselineDir::frozen().copy_to(scratch.path()).unwrap();
    let manifest = copy.read_manifest().unwrap();
    fs::remove_file(copy.path(Fixture::Envelopes)).unwrap();
    copy.write_text_file("extra.json", b"{}").unwrap();

    // Act
    let mismatches = manifest.verify(&copy).unwrap();

    // Assert
    assert!(mismatches.contains(&ManifestMismatch::Missing {
        path: Fixture::Envelopes.relative_path().to_owned()
    }));
    assert!(mismatches.contains(&ManifestMismatch::Unlisted {
        path: "extra.json".to_owned()
    }));
}

#[tokio::test]
async fn compat_manifest_recomputation_matches_the_frozen_manifest() {
    // Arrange
    let dir = BaselineDir::frozen();
    let frozen = dir.read_manifest().unwrap();

    // Act
    let recomputed =
        BaselineManifest::compute(&dir, frozen.reason.clone(), frozen.migration_guide.clone())
            .unwrap();

    // Assert
    assert_eq!(recomputed, frozen);
}
