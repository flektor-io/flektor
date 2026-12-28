use serde_json::json;

use super::{
    CleanupPolicy, ConnectorErrorKind, ExecutionIo, INLINE_MAX_BYTES, PAYLOAD_HARD_MAX_BYTES,
    PayloadBounds, PayloadRef, StreamPolicy,
};

fn valid_digest() -> String {
    format!("sha256:{}", "a".repeat(64))
}

#[test]
fn payload_refs_validate_inline_and_artifact_bounds() {
    // Arrange
    let inline = PayloadRef::inline(json!({"ready": true})).expect("small inline payload");
    let oversized = PayloadRef::Inline {
        value: json!("x".repeat(INLINE_MAX_BYTES)),
    };
    assert_eq!(
        oversized.validate().expect_err("inline limit").code,
        "FLEKTOR.PAYLOAD.TOO_LARGE"
    );

    let artifact = PayloadRef::Artifact {
        reference: "artifact:input".into(),
        digest: valid_digest(),
        size_bytes: PAYLOAD_HARD_MAX_BYTES,
        media_type: Some("application/octet-stream".into()),
    };
    assert!(artifact.validate().is_ok());

    let invalid_artifacts = [
        PayloadRef::Artifact {
            reference: " ".into(),
            digest: valid_digest(),
            size_bytes: 1,
            media_type: None,
        },
        PayloadRef::Artifact {
            reference: "artifact:input".into(),
            digest: "sha256:ABC".into(),
            size_bytes: 1,
            media_type: None,
        },
        PayloadRef::Artifact {
            reference: "artifact:input".into(),
            digest: valid_digest(),
            size_bytes: PAYLOAD_HARD_MAX_BYTES + 1,
            media_type: None,
        },
        PayloadRef::Artifact {
            reference: "artifact:input".into(),
            digest: valid_digest(),
            size_bytes: 1,
            media_type: Some(String::new()),
        },
    ];

    // Act
    let inline_result = inline.validate();
    let oversized_error = oversized.validate().expect_err("inline limit");
    let artifact_result = artifact.validate();
    let artifact_errors = invalid_artifacts
        .iter()
        .map(PayloadRef::validate)
        .collect::<Vec<_>>();

    // Assert
    assert!(inline_result.is_ok());
    assert_eq!(oversized_error.code, "FLEKTOR.PAYLOAD.TOO_LARGE");
    assert!(artifact_result.is_ok());
    assert!(artifact_errors.iter().all(|result| {
        result.as_ref().expect_err("invalid artifact").code == "FLEKTOR.PAYLOAD.INVALID"
    }));
}

#[test]
fn payload_bounds_reject_zero_and_host_ceiling_violations() {
    // Arrange
    let defaults = PayloadBounds::default();
    let mut invalid = Vec::new();
    for field in [
        "inline_max_bytes",
        "upload_max_bytes",
        "download_max_bytes",
        "total_output_max_bytes",
    ] {
        let mut bounds = defaults.clone();
        match field {
            "inline_max_bytes" => bounds.inline_max_bytes = 0,
            "upload_max_bytes" => bounds.upload_max_bytes = 0,
            "download_max_bytes" => bounds.download_max_bytes = 0,
            _ => bounds.total_output_max_bytes = 0,
        }
        invalid.push(bounds);
    }
    let mut inline_too_large = defaults.clone();
    inline_too_large.inline_max_bytes = INLINE_MAX_BYTES as u64 + 1;
    invalid.push(inline_too_large);
    let mut inline_exceeds_upload = defaults.clone();
    inline_exceeds_upload.upload_max_bytes = INLINE_MAX_BYTES as u64 - 1;
    invalid.push(inline_exceeds_upload);
    for field in [
        "upload_max_bytes",
        "download_max_bytes",
        "total_output_max_bytes",
    ] {
        let mut bounds = defaults.clone();
        match field {
            "upload_max_bytes" => bounds.upload_max_bytes = PAYLOAD_HARD_MAX_BYTES + 1,
            "download_max_bytes" => bounds.download_max_bytes = PAYLOAD_HARD_MAX_BYTES + 1,
            _ => bounds.total_output_max_bytes = PAYLOAD_HARD_MAX_BYTES + 1,
        }
        invalid.push(bounds);
    }

    // Act
    let default_result = defaults.validate();
    let invalid_results = invalid
        .iter()
        .map(PayloadBounds::validate)
        .collect::<Vec<_>>();

    // Assert
    assert!(default_result.is_ok());
    for result in invalid_results {
        let error = result.expect_err("invalid bounds");
        assert_eq!(error.code, "FLEKTOR.PAYLOAD.INVALID_BOUNDS");
        assert_eq!(error.kind, ConnectorErrorKind::Validation);
    }
}

#[test]
fn io_defaults_and_cleanup_wire_defaults_are_stable() {
    // Arrange
    let policy = StreamPolicy::default();
    let io = ExecutionIo::default();
    let cleanup: CleanupPolicy = serde_json::from_value(json!({})).expect("cleanup defaults");

    // Act
    let serialized_policy = serde_json::to_value(&policy).expect("policy wire");

    // Assert
    assert_eq!(policy.mode, "inline");
    assert_eq!(policy.max_bytes, INLINE_MAX_BYTES as u64);
    assert_eq!(policy.max_records, 1_000);
    assert_eq!(serialized_policy["mode"], "inline");
    assert!(io.stdin.is_none());
    assert_eq!(io.stdout, policy);
    assert_eq!(io.stderr, policy);
    assert_eq!(io.logs.mode, "structured");
    assert_eq!(io.logs.max_bytes, 1024 * 1024);
    assert_eq!(io.logs.max_records, 1_000);

    assert_eq!(cleanup.timeout_ms, 30_000);
    assert!(!cleanup.remove_recursive);
}

#[test]
fn connector_error_kinds_have_stable_retry_classification_and_names() {
    // Arrange
    let cases = [
        (ConnectorErrorKind::Configuration, "configuration", false),
        (ConnectorErrorKind::Validation, "validation", false),
        (ConnectorErrorKind::Authentication, "authentication", false),
        (ConnectorErrorKind::Authorization, "authorization", false),
        (ConnectorErrorKind::Policy, "policy", false),
        (ConnectorErrorKind::NotFound, "not_found", false),
        (ConnectorErrorKind::Conflict, "conflict", false),
        (ConnectorErrorKind::RateLimited, "rate_limited", true),
        (ConnectorErrorKind::Transient, "transient", true),
        (ConnectorErrorKind::Timeout, "timeout", true),
        (ConnectorErrorKind::Cancelled, "cancelled", false),
        (ConnectorErrorKind::Integrity, "integrity", false),
        (ConnectorErrorKind::Terminal, "terminal", false),
    ];

    // Act
    let actual = cases
        .iter()
        .map(|(kind, _, _)| (kind.as_str(), kind.retryable()))
        .collect::<Vec<_>>();
    let expected = cases
        .iter()
        .map(|(_, name, retryable)| (*name, *retryable))
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(actual, expected);
}
