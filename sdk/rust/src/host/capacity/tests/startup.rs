use super::*;

#[test]
fn warn_mode_returns_findings_and_fail_mode_rejects_startup() {
    // Arrange
    let capacity = json!({
        "expectedStartsPerSecond": 1000.0,
        "meanServiceMs": 100.0,
        "stdServiceMs": 10.0,
        "serviceKind": "blocking",
        "enforcement": "warn"
    });
    let warn = HostConfigEnvelope::parse(&json!({
        "worker": {"concurrency": 1},
        "sessions": {"maxResultSessions": 16},
        "capacity": capacity
    }))
    .expect("warn profile parses");

    // Act
    let normalized = HostConfigNormalizer::normalize(warn, HostConfigInputs::default())
        .expect("warn mode starts");
    let fail = HostConfigEnvelope::parse(&json!({
        "worker": {"concurrency": 1},
        "sessions": {"maxResultSessions": 16},
        "capacity": {
            "expectedStartsPerSecond": 1000.0,
            "meanServiceMs": 100.0,
            "stdServiceMs": 10.0,
            "serviceKind": "blocking",
            "enforcement": "fail"
        }
    }))
    .expect("fail profile parses");
    let error = HostConfigNormalizer::normalize(fail, HostConfigInputs::default())
        .expect_err("fail mode rejects undersized capacity");

    // Assert
    assert!(normalized.capacity_findings.iter().any(|finding| {
        finding.severity == CapacityFindingSeverity::Warning
            && finding.rule == "blocking_worker_concurrency"
    }));
    assert!(error.to_string().contains("sessions_capacity"));
    assert!(error.to_string().contains("sessions.maxResultSessions"));
    assert!(!error.to_string().contains("1000"));
}

#[test]
fn invalid_result_reservation_is_rejected_before_capacity_comparison() {
    // Arrange
    let envelope = HostConfigEnvelope::parse(&json!({
        "capacity": {
            "expectedStartsPerSecond": 1000.0,
            "meanServiceMs": 100.0,
            "stdServiceMs": 10.0,
            "serviceKind": "blocking",
            "startDelayP999Ms": 1000,
            "enforcement": "fail"
        }
    }))
    .expect("capacity profile parses");
    let inputs = HostConfigInputs {
        result_reservation_ms: Some(1),
        ..HostConfigInputs::default()
    };

    // Act
    let error = HostConfigNormalizer::normalize(envelope, inputs)
        .expect_err("out-of-range reservation is invalid");

    // Assert
    assert!(error.to_string().contains("hostConfig.resultReservationMs"));
    assert!(!error.to_string().contains("result_reservation_start_delay"));
}

#[test]
fn descriptor_limit_parser_reads_soft_limit_and_rejects_unlimited_text() {
    // Arrange
    let finite = "Limit                     Soft Limit           Hard Limit           Units\nMax open files            1024                 4096                 files\n";
    let unlimited = "Max open files            unlimited            unlimited            files\n";

    // Act
    let parsed = CapacityInvariantChecker::parse_descriptor_limit(finite);
    let unsupported = CapacityInvariantChecker::parse_descriptor_limit(unlimited);

    // Assert
    assert_eq!(parsed, Some(1024));
    assert_eq!(unsupported, None);
}

#[test]
fn descriptor_check_is_reported_as_unverified_without_a_limit() {
    // Arrange
    let config = EngineRuntimeConfig::host_default();
    let profile = profile();

    // Act
    let findings = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        Some(&profile),
        CapacityCheckOptions {
            result_reservation_ms: 5_000,
        },
        None,
    );

    // Assert
    assert!(findings.iter().any(|finding| {
        finding.rule == "file_descriptor_limit" && finding.severity == CapacityFindingSeverity::Info
    }));
}

#[cfg(target_os = "linux")]
#[test]
fn descriptor_limit_reads_the_process_soft_limit_on_linux() {
    // Act
    let descriptor_limit = CapacityInvariantChecker::descriptor_limit();

    // Assert
    assert!(descriptor_limit.is_some());
}

#[cfg(not(target_os = "linux"))]
#[test]
fn descriptor_limit_is_unverified_outside_linux() {
    // Act
    let descriptor_limit = CapacityInvariantChecker::descriptor_limit();

    // Assert
    assert_eq!(descriptor_limit, None);
}
