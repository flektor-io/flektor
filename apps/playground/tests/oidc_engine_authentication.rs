use std::sync::Arc;

use flektor_host::identity::{OidcIdentityVerifier, OidcOptions};
use flektor_host::transport_impl::{
    EngineAuthenticator, IdentityAuthenticator, RequestMetadata, UnverifiedIdentity,
};
use url::Url;

#[tokio::test]
async fn oidc_verifier_connects_to_engine_authenticator_without_trusting_unverified_identity() {
    // Arrange
    let options = OidcOptions::new(
        Url::parse("https://issuer.example/.well-known/jwks.json").expect("JWKS URL"),
        ["https://issuer.example".to_owned()],
        "flektor-engine",
    )
    .expect("OIDC options");
    let verifier = Arc::new(OidcIdentityVerifier::new(options).expect("OIDC verifier"));
    let authenticator = IdentityAuthenticator::new(verifier, "flektor-engine");
    let request = RequestMetadata {
        operation: "GetInfo".into(),
        identity: UnverifiedIdentity {
            subject: Some("forged-subject".into()),
            kind: Some("admin".into()),
            on_behalf_of: Some("forged-actor".into()),
            token: None,
        },
    };

    // Act
    let result = authenticator.authenticate(&request).await;

    // Assert
    assert_eq!(
        result.expect_err("missing identity token").as_str(),
        "engine authentication failed"
    );
}
