use super::*;

#[test]
fn structural_transport_violation_names_rule_and_keys() {
    // Arrange
    let mut config = EngineRuntimeConfig::host_default();
    config.limits.transport_bytes = config.server.max_request_bytes as usize + 1;

    // Act
    let findings = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        None,
        CapacityCheckOptions::default(),
        None,
    );

    // Assert
    assert!(findings.iter().any(|finding| {
        finding.rule == "server_transport_bytes"
            && finding
                .keys
                .iter()
                .any(|key| key == "server.maxRequestBytes")
            && finding
                .keys
                .iter()
                .any(|key| key == "limits.transportBytes")
            && finding.severity == CapacityFindingSeverity::Error
    }));
}

#[test]
fn every_structural_invariant_detects_its_invalid_boundary() {
    // Arrange
    let defaults = EngineRuntimeConfig::host_default();
    let mut cas_retry = defaults.clone();
    cas_retry.cas_retry_policy.base_delay_ms = 1;
    cas_retry.cas_retry_policy.max_delay_ms = 0;
    let mut terminal_monitor = defaults.clone();
    terminal_monitor.sessions.terminal_monitor.retry_initial_ms = 1;
    terminal_monitor.sessions.terminal_monitor.retry_max_ms = 0;
    let mut claim_lease = defaults.clone();
    claim_lease.worker.claim_lease_ms = 29;
    let mut request_bytes = defaults.clone();
    request_bytes.server.max_request_bytes = 0;
    let mut worker_ceiling = defaults.clone();
    worker_ceiling.worker.concurrency = usize::MAX;
    let mut cache_ceiling = defaults.clone();
    cache_ceiling.workflow_compiler_capacity = usize::MAX;
    let mut result_sessions = defaults;
    result_sessions.sessions.max_result_sessions = 0;
    let cases = [
        (
            "cas_retry_delay_order",
            &["casRetry.baseDelayMs", "casRetry.maxDelayMs"][..],
            cas_retry,
        ),
        (
            "terminal_monitor_retry_order",
            &[
                "sessions.terminalMonitor.retryInitialMs",
                "sessions.terminalMonitor.retryMaxMs",
            ][..],
            terminal_monitor,
        ),
        (
            "worker_claim_lease_renewal",
            &["worker.claimLeaseMs"][..],
            claim_lease,
        ),
        (
            "server_transport_bytes",
            &["server.maxRequestBytes", "limits.transportBytes"][..],
            request_bytes,
        ),
        (
            "worker_concurrency_ceiling",
            &["worker.concurrency"][..],
            worker_ceiling,
        ),
        (
            "cache_capacity_ceiling",
            &[
                "caches.workflowCompilerCapacity",
                "caches.validatedDocumentCapacity",
                "caches.redactionPlanCapacity",
            ][..],
            cache_ceiling,
        ),
        (
            "result_sessions_minimum",
            &["sessions.maxResultSessions"][..],
            result_sessions,
        ),
    ];

    // Act
    let findings = cases.map(|(rule, keys, config)| {
        let findings = CapacityInvariantChecker::check_with_descriptor_limit(
            &config,
            None,
            CapacityCheckOptions::default(),
            None,
        );
        (rule, keys, findings)
    });

    // Assert
    for (rule, keys, findings) in findings {
        let finding = findings
            .iter()
            .find(|finding| finding.rule == rule)
            .unwrap_or_else(|| panic!("missing structural finding: {rule}"));
        assert_eq!(finding.keys, keys, "{rule}");
    }
}

#[test]
fn large_claim_lease_does_not_overflow_the_renewal_invariant() {
    // Arrange
    let mut config = EngineRuntimeConfig::host_default();
    config.worker.claim_lease_ms = u64::MAX;

    // Act
    let findings = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        None,
        CapacityCheckOptions::default(),
        None,
    );

    // Assert
    assert!(
        !findings
            .iter()
            .any(|finding| finding.rule == "worker_claim_lease_renewal")
    );
}

#[test]
fn structural_violation_rejects_startup_with_rule_and_keys() {
    // Arrange
    let mut limits = serde_json::to_value(LimitSet::default()).expect("serialize limits");
    limits["transportBytes"] = json!(64 * 1024 * 1024);
    let envelope =
        HostConfigEnvelope::parse(&json!({"limits": limits})).expect("parse transport limit");

    // Act
    let error = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect_err("inconsistent transport limit rejects startup");

    // Assert
    assert!(error.to_string().contains("server_transport_bytes"));
    assert!(error.to_string().contains("server.maxRequestBytes"));
    assert!(error.to_string().contains("limits.transportBytes"));
}
