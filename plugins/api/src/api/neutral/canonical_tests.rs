use serde_json::json;

use super::{
    DescriptorDigest, canonical_json_bytes, canonicalize_json, is_sha256_digest,
    is_versioned_capability_name,
};

#[test]
fn capability_names_and_digests_require_their_canonical_forms() {
    // Arrange
    let invalid_names = [
        "",
        "flektor",
        "other.http.request.v1",
        "flektor.request",
        "flektor..request.v1",
        "flektor.HTTP.request.v1",
        "flektor.http.v",
        "flektor.http.v1beta",
    ];
    let invalid_digests = [
        "sha256:ABC",
        "sha256:xyz",
        "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ];

    // Act
    let valid_name = is_versioned_capability_name("flektor.http.request.v1");
    let invalid_names = invalid_names
        .iter()
        .map(|name| is_versioned_capability_name(name))
        .collect::<Vec<_>>();
    let valid_digest = is_sha256_digest(&format!("sha256:{}", "a".repeat(64)));
    let invalid_digests = invalid_digests
        .iter()
        .map(|digest| is_sha256_digest(digest))
        .collect::<Vec<_>>();

    // Assert
    assert!(valid_name);
    assert!(invalid_names.iter().all(|valid| !valid));
    assert!(valid_digest);
    assert!(invalid_digests.iter().all(|valid| !valid));
}

#[test]
fn canonical_json_orders_nested_object_keys() {
    // Arrange
    let first = json!({"z": {"last": 1, "first": 2}, "a": [3, {"y": 4, "b": 5}]});
    let second = json!({"a": [3, {"b": 5, "y": 4}], "z": {"first": 2, "last": 1}});

    // Act
    let canonical = canonicalize_json(first.clone());

    // Assert
    assert_eq!(canonical, canonicalize_json(second.clone()));
    assert_eq!(canonical_json_bytes(&first), canonical_json_bytes(&second));
}

#[test]
fn descriptor_digest_sorts_descriptors_and_object_keys() {
    // Arrange
    let descriptors = vec![
        json!({"kind": "zeta", "schemaVersion": 2, "nested": {"z": 1, "a": "x"}}),
        json!({"kind": "alpha", "schemaVersion": 1}),
    ];

    // Act
    let canonical = DescriptorDigest::canonical_json(&descriptors).unwrap();
    let digest = DescriptorDigest::from_descriptors(&descriptors).unwrap();

    // Assert
    assert_eq!(
        canonical,
        br#"[{"kind":"alpha","schemaVersion":1},{"kind":"zeta","nested":{"a":"x","z":1},"schemaVersion":2}]"#
    );
    assert_eq!(
        digest.as_str(),
        "sha256:a5d5cd6c8e4364745bad6b433af130f653976296e7ab165d14580a42ef995967"
    );
}

#[test]
fn descriptor_digest_matches_the_shared_cross_language_vectors() {
    // Arrange
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../contracts/1.0.0/fixtures/plugin-protocol.json"
    ))
    .unwrap();
    let vectors = fixture["descriptorDigestVectors"].as_array().unwrap();

    // Act
    let results = vectors
        .iter()
        .map(|vector| {
            let descriptors = vector["descriptors"].as_array().unwrap();
            let canonical = DescriptorDigest::canonical_json(descriptors).unwrap();
            let digest = DescriptorDigest::from_descriptors(descriptors).unwrap();
            (canonical, digest.as_str().to_owned())
        })
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(
        results,
        vectors
            .iter()
            .map(|vector| {
                (
                    vector["canonicalJson"]
                        .as_str()
                        .unwrap()
                        .as_bytes()
                        .to_vec(),
                    vector["sha256"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>()
    );
}
