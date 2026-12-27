use chrono::{Duration, Utc};
use flektor_host::plugin_manager::{PluginIndex, PluginTrustStore, RootStatus, TrustRoot};
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::to_vec;

#[test]
fn signed_index_is_verified_against_a_test_root() {
    // Arrange
    let random = SystemRandom::new();
    let key_pkcs8 = Ed25519KeyPair::generate_pkcs8(&random).expect("test signing key");
    let signer = Ed25519KeyPair::from_pkcs8(key_pkcs8.as_ref()).expect("test signing key pair");
    let index = PluginIndex::for_registry(
        "integration-test",
        "1.0.0",
        "test-revision",
        Utc::now(),
        Utc::now() + Duration::hours(1),
        Vec::new(),
    )
    .expect("valid index");
    let bytes = to_vec(&index).expect("serialized index");
    let signature = signer.sign(&bytes);
    let root = TrustRoot {
        id: "integration-test-root".into(),
        public_key: signer.public_key().as_ref().to_vec(),
        status: RootStatus::Active,
        not_after: None,
    };
    let mut trust = PluginTrustStore::new(vec![root]);

    // Act
    let verified = trust
        .verify_index("integration-test", &bytes, signature.as_ref())
        .expect("signature from the test root is accepted");

    // Assert
    assert_eq!(verified.registry_id(), "integration-test");
    assert_eq!(verified.signed_by(), "integration-test-root");
    assert_eq!(verified.index().sequence, 1);
}
