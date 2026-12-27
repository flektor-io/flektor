use std::future::pending;
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc as SyncArc;
use std::time::Duration;
#[cfg(unix)]
use tokio::process::Command as ProcessCommand;
use tokio::time::advance as TimeAdvance;

use flektor_plugin_sdk::{
    ConnectorErrorKind, DATA_LIMIT_EXCEEDED, DATA_TIMEOUT, DATA_UNSUPPORTED, DataProviderLimits,
    Invocation, OperatorError, RetryPolicy,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use super::{
    CancellationReport, DataProviderHarness, ExternalExecutionHarness, FaultBehavior,
    FaultyHttpServer, MAX_STALL_DURATION, MassCancellationHarness, ProviderFaultKitError,
    RedactionLocation, RedactionProbe, SeededFaultOutcome, SeededFaults, SeededLatencyProfile,
};

#[test]
fn seeded_latency_is_repeatable_and_respects_percentiles() {
    // Arrange
    let profile = SeededLatencyProfile::benchmark_default(91);

    // Act
    let first = (0..20_000)
        .map(|sequence| profile.sample("/route", sequence))
        .collect::<Vec<_>>();
    let second = (0..20_000)
        .map(|sequence| profile.sample("/route", sequence))
        .collect::<Vec<_>>();
    let mut sorted = first.clone();
    sorted.sort_unstable();

    // Assert
    assert_eq!(first, second);
    assert!(sorted[9_999] >= Duration::from_millis(79));
    assert!(sorted[9_999] <= Duration::from_millis(80));
    assert!(sorted[18_999] >= Duration::from_millis(199));
    assert!(sorted[19_799] >= Duration::from_millis(297));
    assert_eq!(sorted[19_999], Duration::from_millis(300));
    assert!(
        SeededLatencyProfile::new(
            1,
            Duration::from_millis(300),
            Duration::from_millis(200),
            Duration::from_millis(400),
        )
        .is_err()
    );
    let fixed = SeededLatencyProfile::new(
        91,
        Duration::from_millis(1),
        Duration::from_millis(1),
        Duration::from_millis(1),
    )
    .expect("fixed profile");
    assert_eq!(fixed.sample("/route", 13), Duration::from_millis(1));
}

#[test]
fn seeded_faults_select_the_configured_shares_deterministically() {
    // Arrange
    let faults = SeededFaults::new(7, 50, 50, Duration::from_secs(2)).expect("valid faults");

    // Act
    let outcomes = (0..20_000_u64)
        .map(|sequence| faults.outcome("/route", sequence))
        .collect::<Vec<_>>();
    let repeated = (0..20_000_u64)
        .map(|sequence| faults.outcome("/route", sequence))
        .collect::<Vec<_>>();
    let errors = outcomes
        .iter()
        .filter(|outcome| **outcome == SeededFaultOutcome::Error)
        .count();
    let slow = outcomes
        .iter()
        .filter(|outcome| **outcome == SeededFaultOutcome::Slow)
        .count();

    // Assert
    assert_eq!(outcomes, repeated);
    assert!((900..=1_100).contains(&errors), "errors: {errors}");
    assert!((900..=1_100).contains(&slow), "slow: {slow}");
}

#[test]
fn seeded_faults_reject_ratios_above_one_and_unbounded_delays() {
    // Arrange
    let delay = Duration::from_secs(1);

    // Act
    let over_ratio = SeededFaults::new(1, 600, 401, delay);
    let over_delay = SeededFaults::new(1, 0, 10, MAX_STALL_DURATION + Duration::from_secs(1));
    let off = SeededFaults::new(1, 0, 0, delay).expect("faults disabled");

    // Assert
    assert!(over_ratio.is_err());
    assert!(over_delay.is_err());
    assert!(
        (0..1_000).all(|sequence| off.outcome("/route", sequence) == SeededFaultOutcome::Normal)
    );
}

#[tokio::test]
async fn seeded_fault_route_returns_injected_errors_and_counts_requests() {
    // Arrange
    let profile = SeededLatencyProfile::new(9, Duration::ZERO, Duration::ZERO, Duration::ZERO)
        .expect("valid zero-delay profile");
    let faults = SeededFaults::new(3, 1_000, 0, Duration::ZERO).expect("all requests fail");
    let server = FaultyHttpServer::start(vec![(
        "/benchmark".into(),
        FaultBehavior::RespondWithSeededFaults {
            status: 200,
            body: b"ok".to_vec(),
            profile,
            faults,
        },
    )])
    .await
    .expect("server starts");
    let mut client = TcpStream::connect(server.address())
        .await
        .expect("client connects");
    client
        .write_all(b"GET /benchmark HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("request writes");

    // Act
    let mut response = Vec::new();
    client
        .read_to_end(&mut response)
        .await
        .expect("response closes cleanly");
    let response = String::from_utf8(response).expect("response is utf8");

    // Assert
    assert!(response.starts_with("HTTP/1.1 500"), "{response}");
    assert!(response.contains("x-flektor-benchmark-delay-nanos: 0\r\n"));
    assert_eq!(server.seeded_requests(), 1);
}

#[tokio::test]
async fn seeded_latency_response_reports_applied_delay_and_configured_body() {
    // Arrange
    let profile = SeededLatencyProfile::new(9, Duration::ZERO, Duration::ZERO, Duration::ZERO)
        .expect("valid zero-delay profile");
    let body = br#"{"value":7}"#.to_vec();
    let server = FaultyHttpServer::start(vec![(
        "/benchmark".into(),
        FaultBehavior::RespondWithSeededLatency {
            status: 200,
            body: body.clone(),
            profile,
        },
    )])
    .await
    .expect("server starts");
    let mut client = TcpStream::connect(server.address())
        .await
        .expect("client connects");
    client
        .write_all(b"GET /benchmark HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("request writes");

    // Act
    let mut response = Vec::new();
    client
        .read_to_end(&mut response)
        .await
        .expect("response closes cleanly");
    let response = String::from_utf8(response).expect("response is utf8");

    // Assert
    assert!(response.contains("x-flektor-benchmark-delay-nanos: 0\r\n"));
    assert!(response.ends_with(StrFromUtf8(&body).expect("body is utf8")));
    server.shutdown().await.expect("server shuts down");
}

#[tokio::test]
async fn faulty_server_cuts_the_body_after_the_configured_bytes() {
    // Arrange
    let server =
        FaultyHttpServer::start(vec![("/cut".into(), FaultBehavior::CutAfter { bytes: 3 })])
            .await
            .expect("server starts");
    let mut client = TcpStream::connect(server.address())
        .await
        .expect("client connects");
    client
        .write_all(b"GET /cut HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("request writes");

    // Act
    let mut response = Vec::new();
    client
        .read_to_end(&mut response)
        .await
        .expect("truncated response closes cleanly");

    // Assert
    assert!(
        response
            .windows(b"Content-Length: 4".len())
            .any(|window| window == b"Content-Length: 4")
    );
    assert_eq!(response.split(|byte| *byte == b'\n').count(), 5);
    server.shutdown().await.expect("server stops");
}

#[tokio::test]
async fn server_accepts_the_route_count_of_a_thousand_node_workflow() {
    // Arrange
    let routes = |count: usize| {
        (0..count)
            .map(|index| {
                (
                    format!("/node-{index}"),
                    FaultBehavior::Respond {
                        status: 200,
                        body: Vec::new(),
                    },
                )
            })
            .collect::<Vec<_>>()
    };

    // Act
    let accepted = FaultyHttpServer::start(routes(512)).await;
    let rejected = FaultyHttpServer::start(routes(513)).await;

    // Assert
    accepted
        .expect("512 routes start")
        .shutdown()
        .await
        .expect("server stops");
    assert!(matches!(rejected, Err(ProviderFaultKitError::InvalidRoute)));
}

#[tokio::test]
async fn external_execution_harness_starts_and_stops_daemon_and_remote_fixtures() {
    // Arrange
    let harness = ExternalExecutionHarness::new(2, 17).expect("valid harness");
    let routes = vec![(
        "/health".into(),
        FaultBehavior::Respond {
            status: 200,
            body: Vec::new(),
        },
    )];

    // Act
    let daemon = harness
        .start_daemon(routes.clone())
        .await
        .expect("daemon fixture starts");
    let remote = harness
        .start_remote_server(routes)
        .await
        .expect("remote fixture starts");
    let daemon_address = daemon.address();
    let remote_address = remote.address();
    daemon.shutdown().await.expect("daemon fixture stops");
    remote.shutdown().await.expect("remote fixture stops");

    // Assert
    assert_ne!(daemon_address, remote_address);
}

#[cfg(unix)]
#[tokio::test]
async fn external_execution_harness_terminates_and_reaps_a_child_process() {
    // Arrange
    let harness = ExternalExecutionHarness::new(1, 31).expect("valid harness");
    let mut command = ProcessCommand::new("/bin/sleep");
    command.arg("30");
    let process = harness
        .start_process(&mut command)
        .await
        .expect("child process starts");

    // Act
    let status = process.terminate().await.expect("child process is reaped");

    // Assert
    assert!(!status.success());
}

#[tokio::test(start_paused = true)]
async fn faulty_server_stalls_then_completes_and_can_close_a_connection() {
    // Arrange
    let server = FaultyHttpServer::start(vec![
        (
            "/stall".into(),
            FaultBehavior::StallAfter {
                bytes: 2,
                duration: Duration::from_secs(5),
            },
        ),
        ("/reset".into(), FaultBehavior::ResetConnection),
    ])
    .await
    .expect("server starts");
    let mut stalled = TcpStream::connect(server.address())
        .await
        .expect("stall client connects");
    stalled
        .write_all(b"GET /stall HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("stall request writes");
    server.wait_for_requests(1).await;
    let mut header = Vec::new();
    let mut byte = [0_u8; 1];
    while !header.ends_with(b"\r\n\r\n") {
        stalled
            .read_exact(&mut byte)
            .await
            .expect("response header is written");
        header.push(byte[0]);
    }
    let mut prefix = [0_u8; 2];
    stalled
        .read_exact(&mut prefix)
        .await
        .expect("configured response prefix is written");

    // Act
    TimeAdvance(Duration::from_secs(5)).await;
    let mut stalled_response = prefix.to_vec();
    stalled
        .read_to_end(&mut stalled_response)
        .await
        .expect("stalled response completes");
    let mut reset = TcpStream::connect(server.address())
        .await
        .expect("reset client connects");
    reset
        .write_all(b"GET /reset HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("reset request writes");
    let mut reset_response = Vec::new();
    reset
        .read_to_end(&mut reset_response)
        .await
        .expect("peer close is observed");

    // Assert
    assert_eq!(stalled_response, b"xxx");
    assert!(reset_response.is_empty());
    assert_eq!(server.requests().len(), 2);
    server.shutdown().await.expect("server stops");
}

#[tokio::test(start_paused = true)]
async fn mass_cancellation_harness_reports_invocations_that_ignore_cancellation() {
    // Arrange
    let harness = MassCancellationHarness::new(4, 19).expect("valid harness");
    let (cancelled_sender, mut cancelled_receiver) = mpsc::unbounded_channel();
    let sender = SyncArc::new(cancelled_sender);
    let run = tokio::spawn(async move {
        harness
            .run(move |_, context| {
                let sender = SyncArc::clone(&sender);
                async move {
                    context.cancelled().await;
                    let _ = sender.send(());
                    pending::<Result<(), OperatorError>>().await
                }
            })
            .await
    });

    // Act
    for _ in 0..4 {
        cancelled_receiver
            .recv()
            .await
            .expect("each invocation observes cancellation");
    }
    TimeAdvance(Duration::from_millis(300)).await;
    let report = run.await.expect("harness joins");

    // Assert
    assert_eq!(report.started, 4);
    assert_eq!(report.leaked_tasks, 4);
    assert_eq!(report.cancelled, 0);
}

#[tokio::test]
async fn mass_cancellation_harness_accepts_all_cancelled_invocations() {
    // Arrange
    let harness = MassCancellationHarness::new(8, 23).expect("valid harness");

    // Act
    let report = harness
        .run(|_, context| async move {
            context.cancelled().await;
            Err(OperatorError::cancelled())
        })
        .await;

    // Assert
    assert_eq!(
        report,
        CancellationReport {
            started: 8,
            cancelled: 8,
            ..CancellationReport::default()
        }
    );
    assert!(report.is_clean());
}

#[tokio::test]
async fn faulty_server_tracks_connection_closure_after_cancellation() {
    // Arrange
    let server = FaultyHttpServer::start(vec![("/hang".into(), FaultBehavior::HangForever)])
        .await
        .expect("server starts");
    let harness = MassCancellationHarness::new(8, 42).expect("valid harness");
    let address = server.address();

    // Act
    let report = harness
        .run_with_server(&server, 1, move |_, context| {
            async move {
                tokio::select! {
                    biased;
                    _ = context.cancelled() => Err(OperatorError::cancelled()),
                    _ = async move {
                        let client = TcpStream::connect(address).await;
                        if let Ok(mut client) = client {
                            let _ = client.write_all(b"GET /hang HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
                            let mut response = Vec::new();
                            let _ = client.read_to_end(&mut response).await;
                        }
                    } => Ok(()),
                }
            }
        })
        .await;

    // Assert
    assert!(report.observed_requests > 0);
    assert_eq!(report.cancelled, 8);
    assert_eq!(report.leaked_tasks, 0);
    assert_eq!(report.open_connections, 0);
    assert!(report.is_clean());
    server.shutdown().await.expect("server stops");
}

#[test]
fn redaction_probe_reports_a_leak_without_returning_the_sentinel() {
    // Arrange
    let sentinel = "SENTINEL_PROVIDER_CREDENTIAL";
    let probe = RedactionProbe::new([sentinel]);

    // Act
    let error = probe
        .assert_absent(&format!("request failed: {sentinel}"))
        .expect_err("sentinel is detected");

    // Assert
    assert_eq!(error.location, RedactionLocation::DebugOutput);
    assert!(!error.to_string().contains(sentinel));
}

#[test]
fn data_provider_harness_derives_write_identity_and_rejects_missing_keys() {
    // Arrange
    let harness = DataProviderHarness::new(1, 19).expect("valid harness");
    let invocation = Invocation {
        invocation_id: "invocation-1".into(),
        idempotency_key: "request-1".into(),
        ..Default::default()
    };

    // Act
    let identity = harness
        .write_identity(&invocation, "flektor.sql", "execute")
        .expect("identity is derived");
    let missing = harness
        .write_identity(&Invocation::default(), "flektor.sql", "execute")
        .expect_err("missing identity is rejected");

    // Assert
    assert_eq!(identity.invocation_id, "invocation-1");
    assert!(!identity.effect_key.is_empty());
    assert_eq!(missing.code, DATA_UNSUPPORTED);
}

#[test]
fn data_provider_harness_checks_retry_classification_limits_and_redaction() {
    // Arrange
    let harness = DataProviderHarness::new(1, 23).expect("valid harness");
    let limits = DataProviderLimits {
        max_open_cursors: 1,
        ..Default::default()
    };
    let budget = harness.budget(limits).expect("valid budget");
    let cursor = budget.acquire_cursor().expect("first cursor admitted");
    let probe = harness.redaction_probe(["DATA_PROVIDER_SECRET"]);

    // Act
    let second_cursor = budget.acquire_cursor();
    let classified = harness.classify(&ConnectorErrorKind::Timeout);
    let retry_safe = harness.permits_automatic_retry(RetryPolicy::Safe);
    let retry_unsafe = harness.permits_automatic_retry(RetryPolicy::Unsafe);
    let redaction = probe.assert_absent(&"public diagnostic");

    // Assert
    assert_eq!(
        second_cursor.expect_err("cursor budget is enforced").code,
        DATA_LIMIT_EXCEEDED
    );
    assert_eq!(classified.code(), DATA_TIMEOUT);
    assert!(retry_safe);
    assert!(!retry_unsafe);
    assert!(redaction.is_ok());
    drop(cursor);
}

#[tokio::test]
async fn data_provider_harness_cancels_256_invocations_without_leaks() {
    // Arrange
    let harness = DataProviderHarness::new(256, 29).expect("valid harness");

    // Act
    let report = harness
        .cancellation()
        .run(|_, cancellation| async move {
            cancellation.cancelled().await;
            Err(OperatorError::cancelled())
        })
        .await;

    // Assert
    assert_eq!(report.started, 256);
    assert_eq!(report.cancelled, 256);
    assert!(report.is_clean());
}

#[test]
fn redaction_probe_checks_captured_log_records() {
    // Arrange
    let probe = RedactionProbe::new(["SENTINEL_LOG_VALUE"]);

    // Act
    let result = probe.capture_logs(|| vec!["provider request failed".into()]);

    // Assert
    assert_eq!(
        result.expect("logs contain no secret"),
        vec!["provider request failed"]
    );
}

#[test]
fn redaction_probe_reports_a_leak_in_captured_logs_without_exposing_it() {
    // Arrange
    let sentinel = "SENTINEL_LOG_CREDENTIAL";
    let probe = RedactionProbe::new([sentinel]);

    // Act
    let error = probe
        .capture_logs(|| vec![format!("provider request failed: {sentinel}")])
        .expect_err("secret log record is detected");

    // Assert
    assert_eq!(error.location, RedactionLocation::CapturedLog);
    assert!(!error.to_string().contains(sentinel));
}

#[tokio::test]
async fn redaction_probe_rejects_invalid_server_configuration() {
    // Arrange
    let routes = vec![(
        "/redirect".into(),
        FaultBehavior::Redirect {
            location: "/unsafe\r\nX-Leak: yes".into(),
        },
    )];

    // Act
    let result = FaultyHttpServer::start(routes).await;

    // Assert
    assert!(matches!(
        result,
        Err(ProviderFaultKitError::InvalidResponse)
    ));
}
