use super::*;

#[test]
fn rules_reproduce_the_reference_capacity_vector() {
    // Arrange
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../../contracts/1.0.0/fixtures/capacity-formulas.json"
    ))
    .expect("capacity formulas fixture");
    let cases = fixture["cases"].as_array().expect("capacity formula cases");

    // Act
    let outcomes = cases
        .iter()
        .map(|case| {
            let inputs = &case["inputs"];
            let expected = &case["expected"];
            let mut profile = profile();
            profile.expected_starts_per_second = inputs["rate_per_minute"].as_f64().unwrap() / 60.0;
            profile.mean_service_ms = inputs["mean_s"].as_f64().unwrap() * 1_000.0;
            profile.std_service_ms = inputs["std_s"].as_f64().unwrap() * 1_000.0;
            profile.service_kind = match inputs["service_kind"].as_str().unwrap() {
                "blocking" => CapacityServiceKind::Blocking,
                "timer" => CapacityServiceKind::Timer,
                "cpu" => CapacityServiceKind::Cpu,
                "mixed" => CapacityServiceKind::Mixed,
                kind => panic!("unsupported service kind: {kind}"),
            };
            profile.memory_budget_mib = inputs["memory_mib"].as_u64();
            profile.bytes_per_inflight = inputs["bytes_per_inflight"].as_u64();
            profile.start_delay_p999_ms = inputs["start_delay_p999_ms"].as_u64();

            let mut config = EngineRuntimeConfig::host_default();
            let session_case = &expected["sessions.maxResultSessions"];
            if let Some(value) = session_case["value"].as_u64() {
                config.sessions.max_result_sessions = value;
            }
            let worker_case = &expected["worker.concurrency"];
            if profile.service_kind == CapacityServiceKind::Blocking {
                if let Some(value) = worker_case["value"].as_u64() {
                    config.worker.concurrency = value as usize;
                } else if worker_case["status"] == "no_fit" {
                    config.worker.concurrency = MAX_RUNTIME_WORKER_CONCURRENCY;
                }
            }
            let result_reservation_ms = expected["resultReservationMs"]["value"]
                .as_u64()
                .unwrap_or(5_000);

            let findings = CapacityInvariantChecker::check_with_descriptor_limit(
                &config,
                Some(&profile),
                CapacityCheckOptions {
                    result_reservation_ms,
                },
                Some(u64::MAX),
            );
            let mean_inflight =
                profile.expected_starts_per_second * profile.mean_service_ms / 1_000.0;
            let p999_inflight = mean_inflight + 3.09 * mean_inflight.sqrt();
            let memory_exceeds_budget = profile
                .memory_budget_mib
                .zip(profile.bytes_per_inflight)
                .is_some_and(|(budget, bytes)| {
                    p999_inflight * bytes as f64 > budget as f64 * 1_048_576.0
                });
            (
                case["name"].as_str().unwrap(),
                session_case.get("status").and_then(Value::as_str),
                worker_case.get("status").and_then(Value::as_str),
                profile.service_kind,
                memory_exceeds_budget,
                findings,
            )
        })
        .collect::<Vec<_>>();

    // Assert
    for (name, session_status, worker_status, service_kind, memory_exceeds_budget, findings) in
        outcomes
    {
        let sessions_warn = findings
            .iter()
            .any(|finding| finding.rule == "sessions_capacity");
        let memory_warn = findings
            .iter()
            .any(|finding| finding.rule == "memory_budget");
        assert_eq!(memory_warn, memory_exceeds_budget, "{name}");
        if let Some(session_status) = session_status {
            if session_status == "ready" {
                assert!(!sessions_warn, "{name}");
            } else {
                assert!(sessions_warn || memory_warn, "{name}");
            }
        }
        if service_kind == CapacityServiceKind::Blocking
            && let Some(worker_status) = worker_status
        {
            let worker_warn = findings
                .iter()
                .any(|finding| finding.rule == "blocking_worker_concurrency");
            assert_eq!(worker_warn, worker_status == "no_fit", "{name}");
        }
    }
}

#[test]
fn capacity_estimates_accept_exact_limits_and_warn_below_them() {
    // Arrange
    let mut config = EngineRuntimeConfig::host_default();
    config.worker.concurrency = 5;
    config.sessions.max_result_sessions = 6;
    let profile = profile();

    // Act
    let at_limit = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        Some(&profile),
        CapacityCheckOptions::default(),
        Some(u64::MAX),
    );
    config.worker.concurrency = 4;
    config.sessions.max_result_sessions = 5;
    let below_limit = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        Some(&profile),
        CapacityCheckOptions::default(),
        Some(u64::MAX),
    );

    // Assert
    assert!(!at_limit.iter().any(|finding| {
        finding.rule == "blocking_worker_concurrency" || finding.rule == "sessions_capacity"
    }));
    for rule in ["blocking_worker_concurrency", "sessions_capacity"] {
        assert!(
            below_limit.iter().any(|finding| finding.rule == rule),
            "{rule}"
        );
    }
}

#[test]
fn memory_limit_reference_vector_reports_the_budget_finding() {
    // Arrange
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../../contracts/1.0.0/fixtures/capacity-formulas.json"
    ))
    .expect("capacity formulas fixture");
    let inputs = &fixture["cases"][3]["inputs"];
    let mut profile = profile();
    profile.expected_starts_per_second = inputs["rate_per_minute"].as_f64().unwrap() / 60.0;
    profile.mean_service_ms = inputs["mean_s"].as_f64().unwrap() * 1_000.0;
    profile.std_service_ms = inputs["std_s"].as_f64().unwrap() * 1_000.0;
    profile.memory_budget_mib = inputs["memory_mib"].as_u64();
    profile.bytes_per_inflight = inputs["bytes_per_inflight"].as_u64();
    let config = EngineRuntimeConfig::host_default();

    // Act
    let findings = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        Some(&profile),
        CapacityCheckOptions::default(),
        Some(u64::MAX),
    );

    // Assert
    assert!(
        findings
            .iter()
            .any(|finding| finding.rule == "memory_budget")
    );
}

#[test]
fn hard_limit_reference_vector_reports_insufficient_sessions() {
    // Arrange
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../../contracts/1.0.0/fixtures/capacity-formulas.json"
    ))
    .expect("capacity formulas fixture");
    let inputs = &fixture["cases"][4]["inputs"];
    let mut profile = profile();
    profile.expected_starts_per_second = inputs["rate_per_minute"].as_f64().unwrap() / 60.0;
    profile.mean_service_ms = inputs["mean_s"].as_f64().unwrap() * 1_000.0;
    profile.std_service_ms = inputs["std_s"].as_f64().unwrap() * 1_000.0;
    profile.service_kind = CapacityServiceKind::Timer;
    profile.memory_budget_mib = inputs["memory_mib"].as_u64();
    profile.bytes_per_inflight = inputs["bytes_per_inflight"].as_u64();
    let config = EngineRuntimeConfig::host_default();

    // Act
    let findings = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        Some(&profile),
        CapacityCheckOptions::default(),
        Some(u64::MAX),
    );

    // Assert
    assert!(
        findings
            .iter()
            .any(|finding| finding.rule == "sessions_capacity")
    );
}

#[test]
fn optional_capacity_rules_are_skipped_without_a_profile() {
    // Arrange
    let config = EngineRuntimeConfig::host_default();

    // Act
    let findings = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        None,
        CapacityCheckOptions {
            result_reservation_ms: 5_000,
        },
        None,
    );

    // Assert
    assert!(findings.is_empty());
}

#[test]
fn capacity_rules_do_not_modify_effective_configuration() {
    // Arrange
    let config = EngineRuntimeConfig::host_default();
    let original = config.clone();
    let profile = profile();

    // Act
    let _ = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        Some(&profile),
        CapacityCheckOptions {
            result_reservation_ms: 5_000,
        },
        Some(u64::MAX),
    );

    // Assert
    assert_eq!(config, original);
}

#[test]
fn declared_memory_and_start_delay_inputs_enable_their_rules() {
    // Arrange
    let mut config = EngineRuntimeConfig::host_default();
    config.sessions.max_result_sessions = 16;
    config.worker.concurrency = 16;
    let mut profile = profile();
    profile.expected_starts_per_second = 1_000.0;
    profile.mean_service_ms = 100.0;
    profile.memory_budget_mib = Some(1);
    profile.bytes_per_inflight = Some(1_048_576);
    profile.start_delay_p999_ms = Some(2_000);

    // Act
    let findings = CapacityInvariantChecker::check_with_descriptor_limit(
        &config,
        Some(&profile),
        CapacityCheckOptions {
            result_reservation_ms: 1_000,
        },
        Some(u64::MAX),
    );

    // Assert
    for rule in [
        "sessions_capacity",
        "memory_budget",
        "result_reservation_start_delay",
    ] {
        assert!(
            findings.iter().any(|finding| finding.rule == rule),
            "{rule}"
        );
    }
}
