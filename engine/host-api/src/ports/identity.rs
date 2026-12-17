//! Request identity signing, verification, and replay-protection contracts.
//!
//! Claims carry audience and time-window constraints; verifiers enforce those
//! constraints and bound memory used to reject repeated token identifiers.

use chrono::Duration;
pub const IDENTITY_HEADER: &str = "x-flektor-identity-v1";
pub const IDENTITY_ALGORITHM: &str = "Ed25519";
pub const DEFAULT_IDENTITY_LEEWAY: Duration = Duration::seconds(30);
pub const DEFAULT_IDENTITY_REPLAY_CAPACITY: usize = 4_096;

mod accepted_tokens;
mod model;
mod revocations;
mod signing;

pub use accepted_tokens::{
    AcceptedTokens, AcceptedTokensError, AcceptedTokensStatus, MAX_ACCEPTED_TOKEN_OVERLAP,
};
pub use model::*;
pub use revocations::{
    MAX_REVOKED_SESSIONS, RevocationList, RevocationListError, RevocationSnapshot, RevokedSession,
};
#[cfg(test)]
use signing::ReplayCache;
pub use signing::{IdentityKeyPair, TestIdentity, TestIdentitySigner, TestIdentityVerifier};

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use futures::executor::block_on as ExecutorBlockOn;

    use crate::domain::error::{ErrorCode, FlektorError};
    use crate::ports::identity::{
        IdentityClaims, IdentityError, IdentityKeyPair, IdentityMode, ReplayCache,
        RequestIdentitySigner, RequestIdentityVerifier, TestIdentity, TestIdentityVerifier,
        VerifiedIdentity,
    };
    use chrono::Duration;
    use chrono::Utc;

    fn signed(identity: &TestIdentity, claims: IdentityClaims) -> String {
        ExecutorBlockOn(identity.signer().sign(claims)).expect("token")
    }

    #[test]
    fn claims_built_for_an_audience_are_centred_on_the_current_time() {
        // Arrange
        let audience = "audience";

        // Act
        let claims = IdentityClaims::for_audience(audience);

        // Assert
        assert_eq!(claims.aud, audience);
        assert!(claims.nbf <= claims.iat);
        assert!(claims.exp >= claims.iat);
        assert_eq!(claims.jti.len(), 32);
    }

    #[test]
    fn claims_whose_window_is_inverted_are_rejected() {
        // Arrange
        let now = Utc
            .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .expect("timestamp");
        let inverted = IdentityClaims {
            nbf: now.timestamp() + 100,
            exp: now.timestamp(),
            ..IdentityClaims::at("audience", now)
                .with_issuer("issuer")
                .with_key_id("key-1")
        };

        // Act
        let result = inverted.validate();

        // Assert
        assert!(matches!(result, Err(IdentityError::InvalidClaims(_))));
    }

    #[test]
    fn every_identity_error_maps_to_its_metric_label_and_envelope() {
        // Arrange
        let errors = [
            IdentityError::MissingToken,
            IdentityError::MalformedToken("bad".into()),
            IdentityError::InvalidClaims("bad".into()),
            IdentityError::UnknownKey { kid: "k".into() },
            IdentityError::BadSignature,
            IdentityError::Expired { exp: 1, now: 2 },
            IdentityError::NotYetValid { nbf: 2, now: 1 },
            IdentityError::AudienceMismatch {
                expected: "a".into(),
                got: "b".into(),
            },
            IdentityError::Replayed { jti: "j".into() },
            IdentityError::UnsupportedAlgorithm {
                got: "RS256".into(),
            },
            IdentityError::ReplayCacheFull,
            IdentityError::KeyMaterial,
        ];

        // Act
        let labels = errors.each_ref().map(IdentityError::metric_result);
        let envelopes = errors
            .iter()
            .cloned()
            .map(FlektorError::from)
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(
            labels,
            [
                "missing",
                "invalid",
                "invalid",
                "unknown_key",
                "signature",
                "expired",
                "not_yet_valid",
                "audience",
                "replayed",
                "algorithm",
                "cache_full",
                "key_material"
            ]
        );
        assert!(
            envelopes
                .iter()
                .all(|envelope| !envelope.details.is_empty())
        );
        assert_eq!(envelopes[5].details["reason"], "expired");
        assert_eq!(envelopes[6].details["reason"], "not_yet_valid");
        assert_eq!(envelopes[7].details["expected"], "a");
    }

    #[test]
    fn the_key_material_never_appears_in_a_debug_form() {
        // Arrange
        let identity = TestIdentity::generate("key-1", "issuer").expect("identity");

        // Act
        let key = format!("{:?}", IdentityKeyPair::generate("key-2").expect("key"));
        let signer = format!("{:?}", identity.signer());
        let verifier = format!("{:?}", identity.verifier());
        let whole = format!("{identity:?}");

        // Assert
        assert!(key.contains("<redacted>"));
        assert!(signer.contains("<redacted>"));
        assert!(verifier.contains("<bounded cache>"));
        assert!(whole.contains("key-1"));
    }

    #[test]
    fn the_identity_exposes_its_key_id_and_public_key_through_every_layer() {
        // Arrange
        let identity = TestIdentity::generate("key-1", "issuer").expect("identity");

        // Act
        let identity_key = identity.key_id().to_string();
        let signer_key = identity.signer().key_id().to_string();
        let public = identity.public_key().to_vec();
        let signer_public = identity.signer().public_key().to_vec();

        // Assert
        assert_eq!(identity_key, "key-1");
        assert_eq!(signer_key, "key-1");
        assert_eq!(public, signer_public);
        assert!(!public.is_empty());
    }

    #[test]
    fn a_token_that_does_not_match_the_contract_is_rejected() {
        // Arrange
        let identity = TestIdentity::generate("key-1", "issuer").expect("identity");
        let now = Utc
            .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .expect("timestamp");
        let verifier = identity.verifier();
        let token = signed(
            &identity,
            IdentityClaims::at("audience", now).with_jti("jti-1"),
        );
        let mut parts = token.split('.');
        let header = parts.next().expect("header").to_string();
        let claims = parts.next().expect("claims").to_string();
        let signature = parts.next().expect("signature").to_string();

        // Act
        let too_few = verifier.verify_inner("only.two", "audience", now);
        let bad_header =
            verifier.verify_inner(&format!("!!.{claims}.{signature}"), "audience", now);
        let tampered =
            verifier.verify_inner(&format!("{header}.{claims}.{header}"), "audience", now);
        let wrong_audience = verifier.verify_inner(&token, "other", now);

        // Assert
        assert!(too_few.is_err());
        assert!(bad_header.is_err());
        assert!(matches!(tampered, Err(IdentityError::BadSignature)));
        assert!(matches!(
            wrong_audience,
            Err(IdentityError::AudienceMismatch { .. })
        ));
    }

    #[test]
    fn a_token_outside_its_validity_window_is_rejected() {
        // Arrange
        let identity = TestIdentity::generate("key-1", "issuer").expect("identity");
        let now = Utc
            .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .expect("timestamp");
        let token = signed(
            &identity,
            IdentityClaims::at("audience", now).with_jti("jti-window"),
        );

        // Act
        let too_early =
            identity
                .verifier()
                .verify_inner(&token, "audience", now - chrono::Duration::hours(1));
        let too_late =
            identity
                .verifier()
                .verify_inner(&token, "audience", now + chrono::Duration::hours(1));

        // Assert
        assert!(matches!(too_early, Err(IdentityError::NotYetValid { .. })));
        assert!(matches!(too_late, Err(IdentityError::Expired { .. })));
    }

    #[test]
    fn a_token_signed_by_an_unknown_key_is_rejected() {
        // Arrange
        let identity = TestIdentity::generate("key-1", "issuer").expect("identity");
        let now = Utc
            .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
            .single()
            .expect("timestamp");
        let token = signed(
            &identity,
            IdentityClaims::at("audience", now).with_jti("jti-unknown"),
        );
        identity.verifier().remove_key("key-1");

        // Act
        let result = identity.verifier().verify_inner(&token, "audience", now);

        // Assert
        assert!(matches!(result, Err(IdentityError::UnknownKey { .. })));
    }

    #[test]
    fn a_replay_cache_that_is_full_depends_on_the_identity_mode() {
        // Arrange
        let strict = TestIdentityVerifier::new(1);
        let permissive = TestIdentityVerifier::with_mode(1, IdentityMode::Permissive);
        let mut cache = ReplayCache::new(1);

        // Act
        let first = cache.check_and_insert("a", 100, 1, false);
        let replayed = cache.check_and_insert("a", 100, 1, false);
        let full = cache.check_and_insert("b", 100, 1, false);
        let full_permissive = cache.check_and_insert("c", 100, 1, true);

        // Assert
        assert!(first.is_ok());
        assert!(matches!(replayed, Err(IdentityError::Replayed { .. })));
        assert!(matches!(full, Err(IdentityError::ReplayCacheFull)));
        assert!(full_permissive.is_ok());
        assert_eq!(strict.mode(), IdentityMode::Required);
        assert_eq!(permissive.mode(), IdentityMode::Permissive);
    }

    #[test]
    fn an_expired_entry_is_dropped_from_the_replay_cache() {
        // Arrange
        let mut cache = ReplayCache::new(4);
        cache.check_and_insert("a", 10, 1, false).expect("inserts");

        // Act
        let after_expiry = cache.check_and_insert("a", 100, 50, false);

        // Assert
        assert!(after_expiry.is_ok());
    }

    #[tokio::test]
    async fn identity_signing_verification_and_replay_protection_are_enforced() {
        // Arrange
        let identity = TestIdentity::generate("key-1", "issuer").unwrap();
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let claims = IdentityClaims::at("audience", now)
            .with_subject("subject")
            .with_jti("unique-jti");

        // Act
        let token = identity.signer().sign(claims).await.unwrap();
        let verified = identity
            .verifier()
            .verify(&token, "audience", now)
            .await
            .unwrap();
        let replay = identity.verifier().verify(&token, "audience", now).await;

        // Assert
        assert_eq!(verified.principal.subject, "subject");
        assert_eq!(verified.key_id, "key-1");
        assert!(matches!(replay, Err(IdentityError::Replayed { .. })));
    }

    #[tokio::test]
    async fn identity_admission_modes_distinguish_missing_tokens_and_verifier_failures() {
        let now = Utc::now();

        // Arrange
        let identity = TestIdentity::generate("key-1", "issuer").unwrap();

        // Act
        let disabled =
            VerifiedIdentity::admit_identity(None, None, "audience", now, IdentityMode::Disabled)
                .await;
        let permissive = VerifiedIdentity::admit_identity(
            Some(identity.verifier()),
            Some("malformed"),
            "audience",
            now,
            IdentityMode::Permissive,
        )
        .await;
        let required =
            VerifiedIdentity::admit_identity(None, None, "audience", now, IdentityMode::Required)
                .await;
        let claims = IdentityClaims::at("audience", now)
            .with_issuer("issuer")
            .with_key_id("key-1")
            .with_jti("admission-jti");
        let token = identity.signer().sign(claims).await.unwrap();
        let accepted = VerifiedIdentity::admit_identity(
            Some(identity.verifier()),
            Some(&token),
            "audience",
            now,
            IdentityMode::Required,
        )
        .await;

        // Assert
        assert_eq!(disabled.unwrap(), None);
        assert_eq!(permissive.unwrap(), None);
        assert!(matches!(required, Err(IdentityError::MissingToken)));
        assert!(accepted.unwrap().is_some());
    }

    #[test]
    fn identity_claims_and_errors_validate_required_fields_and_metrics() {
        // Arrange
        let now = Utc.timestamp_opt(100, 0).single().unwrap();
        let valid = IdentityClaims::at("audience", now)
            .with_issuer("issuer")
            .with_key_id("key")
            .with_leeway(Duration::seconds(10));
        let invalid = IdentityClaims::at("audience", now);

        // Act
        let valid_result = valid.validate();
        let invalid_result = invalid.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_result.is_err());
        assert_eq!(IdentityError::MissingToken.metric_result(), "missing");
        assert_eq!(
            IdentityError::Expired { exp: 1, now: 2 }.metric_result(),
            "expired"
        );
        assert_eq!(
            IdentityError::MissingToken.error_code(),
            ErrorCode::PolicyRejected
        );
    }
}
