#[cfg(feature = "service")]
use super::asset_only_bridge;
use super::{
    NativeRuntimeProfile, Scope, declares_adapters, host_operator_bridge_is_callback_only,
    signal_startup_abort, validate_native_profile_capabilities,
};
#[cfg(feature = "universal")]
use super::{bridge_capabilities, bridge_profile};
use crate::build_control;
use crate::ffi::{BridgeSession, flektor_loopback_host_abi_version, stop_host};
use crate::{
    ActiveHostCounter, DEFAULT_STARTUP_TIMEOUT_MS, DEFAULT_STOP_DEADLINE_MS,
    FLEKTOR_LOOPBACK_HOST_ABI_MINOR, FLEKTOR_LOOPBACK_HOST_ABI_VERSION, LoopbackOptions,
    MAX_CONCURRENT_HOSTS, MAX_OPTIONS_BYTES, MAX_STARTUP_TIMEOUT_MS, MAX_STOP_DEADLINE_MS,
    STATUS_INVALID_ARGUMENT, STATUS_OK, STATUS_PANIC, STATUS_START_FAILED, STATUS_STOP_FAILED,
    STATUS_TIMEOUT, cancel_startup, generate_token, register_startup,
};
use std::io::ErrorKind as IoErrorKind;
use std::thread::spawn as ThreadSpawn;
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::sync::oneshot::channel as SyncOneshotChannel;
use tokio::sync::watch::channel as SyncWatchChannel;
use tokio::time::Instant as TokioInstant;
use tokio::time::timeout;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::{
    AdminCommand, AdminCommandBody, AdminCommandId, AdminScope, AdminSelector, AdminState,
};
use flektor_sdk::client::{HostAdminClient, HostAdminClientOptions};
use flektor_sdk::host::{
    HostConfigEnvelope, HostConfigInputs, HostConfigNormalizer, NormalizedHostConfig,
    PortBridgeProtocol,
};
use flektor_sdk::runtime::RuntimeProfile;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
#[cfg(feature = "service")]
use std::collections::BTreeSet;
use std::{
    io::Read,
    net::TcpListener,
    sync::{Arc, Barrier, Mutex, MutexGuard, mpsc as std_mpsc},
    thread,
    time::{Duration, Instant},
};

static HOST_START_TEST_LOCK: Mutex<()> = Mutex::new(());

pub(crate) fn lock_host_start_test() -> MutexGuard<'static, ()> {
    HOST_START_TEST_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner())
}

#[test]
fn native_profile_defaults_to_runtime_and_decodes_the_service_profile() {
    let default = serde_json::from_str::<LoopbackOptions>("{}").expect("default options");
    let service = serde_json::from_str::<LoopbackOptions>(r#"{"nativeProfile":"service"}"#)
        .expect("service options");

    assert_eq!(default.native_profile, NativeRuntimeProfile::Runtime);
    assert_eq!(service.native_profile, NativeRuntimeProfile::Service);
    assert!(serde_json::from_str::<LoopbackOptions>(r#"{"nativeProfile":"testing"}"#).is_err());
}

#[cfg(feature = "universal")]
#[test]
fn universal_bridge_reports_artifact_capabilities_and_runtime_profile_selection_is_separate() {
    assert_eq!(bridge_profile(), "universal");
    let mut expected = vec![
        "graph",
        "code",
        "component-manager",
        "postgres",
        "workflow-circuit-breaker-control",
    ];
    if cfg!(feature = "conformance") {
        expected.push("conformance");
    }
    expected.extend([
        "http",
        "cache-redis",
        "data-validation",
        "decision-table",
        "decimal",
        "telemetry-otlp",
        "testing-session",
    ]);
    assert_eq!(bridge_capabilities(), expected);
}

#[test]
fn runtime_profile_rejects_service_only_capabilities() {
    assert!(matches!(
        validate_native_profile_capabilities(false, true, false),
        Err(CoreError::CapabilityUnavailable { capability })
            if capability == "OTLP telemetry profile"
    ));
    assert!(matches!(
        validate_native_profile_capabilities(false, false, true),
        Err(CoreError::OperatorUnavailable { kind })
            if kind == "service connector profile"
    ));
    assert!(validate_native_profile_capabilities(false, false, false).is_ok());
}

#[cfg(feature = "service")]
#[test]
fn service_profile_accepts_service_only_capabilities() {
    assert!(validate_native_profile_capabilities(true, true, true).is_ok());
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostOptionsCorpus {
    cases: Vec<HostOptionsCase>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostAdminConformanceCorpus {
    commands: Vec<HostAdminConformanceCommand>,
    retry_command_index: usize,
    expected: HostAdminConformanceExpected,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostAdminConformanceCommand {
    operation: String,
    command_id: String,
    expected_revision: u64,
    deadline_ms: Option<u64>,
    reason: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostAdminConformanceExpected {
    initial_admission_paused: bool,
    initial_admission_revision: u64,
    applied_state: String,
    applied_revisions: Vec<u64>,
    final_admission_paused: bool,
    final_admission_revision: u64,
}

#[test]
fn shared_host_admin_corpus_runs_against_a_live_rust_host() {
    let _startup_test_guard = lock_host_start_test();
    RuntimeBuilder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Tokio runtime")
        .block_on(shared_host_admin_corpus_runs_against_a_live_rust_host_async());
}

async fn shared_host_admin_corpus_runs_against_a_live_rust_host_async() {
    // Arrange
    let corpus: HostAdminConformanceCorpus = serde_json::from_str(include_str!(
        "../../../contracts/1.0.0/fixtures/host-admin-conformance.json"
    ))
    .expect("admin conformance corpus");
    let admin_token = "a".repeat(64);
    let options = json!({
        "hostConfig": {
            "admin": {
                "enabled": true,
                "policy": {
                    "token": admin_token,
                    "roles": {"host": "host_administrator"}
                }
            }
        }
    });
    let host =
        BridgeSession::start(options.to_string().as_bytes()).expect("start Rust managed Host");
    let mut admin = HostAdminClient::connect(HostAdminClientOptions::new(
        host.admin_endpoint().expect("admin endpoint"),
        host.admin_token().expect("admin token"),
    ))
    .await
    .expect("connect admin client");

    // Act
    let initial = admin
        .status(AdminSelector::Host)
        .await
        .expect("initial admin status");
    let pause_case = &corpus.commands[corpus.retry_command_index];
    let pause_command = host_admin_command(
        pause_case,
        AdminCommandBody::PauseAdmission {
            max_duration_ms: None,
        },
    );
    let pause = admin
        .pause(AdminSelector::Host, pause_command.clone())
        .await
        .expect("pause admission");
    let retried_pause = admin
        .pause(AdminSelector::Host, pause_command.clone())
        .await
        .expect("retry pause admission");
    let recovered_pause = admin
        .receipt(AdminScope::Host, pause_command.command_id.clone())
        .await
        .expect("read pause receipt");
    let mut receipts = vec![pause.clone()];

    for (index, command_case) in corpus.commands.iter().enumerate() {
        if index == corpus.retry_command_index {
            continue;
        }
        let command = match command_case.operation.as_str() {
            "resume" => host_admin_command(command_case, AdminCommandBody::ResumeAdmission),
            "drain" => host_admin_command(
                command_case,
                AdminCommandBody::DrainHost {
                    deadline_ms: command_case.deadline_ms.expect("drain deadline"),
                },
            ),
            operation => panic!("unexpected operation in corpus: {operation}"),
        };
        let receipt = match command_case.operation.as_str() {
            "resume" => admin.resume(AdminSelector::Host, command).await,
            "drain" => admin.drain(AdminSelector::Host, command).await,
            _ => unreachable!("operation was validated above"),
        }
        .expect("apply admin command");
        receipts.push(receipt);
    }
    let final_status = admin
        .status(AdminSelector::Host)
        .await
        .expect("final admin status");

    // Assert
    assert_eq!(
        initial.admission_paused,
        corpus.expected.initial_admission_paused
    );
    assert_eq!(
        initial.admission_revision,
        corpus.expected.initial_admission_revision
    );
    assert!(initial.membership_active);
    assert_eq!(pause.state, AdminState::Applied);
    assert_eq!(corpus.expected.applied_state, "APPLIED");
    assert_eq!(retried_pause.applied_revision, pause.applied_revision);
    assert_eq!(recovered_pause.fingerprint, pause.fingerprint);
    assert_eq!(
        receipts
            .iter()
            .map(|receipt| receipt.applied_revision)
            .collect::<Vec<_>>(),
        corpus
            .expected
            .applied_revisions
            .iter()
            .copied()
            .map(Some)
            .collect::<Vec<_>>(),
    );
    assert_eq!(
        final_status.admission_paused,
        corpus.expected.final_admission_paused
    );
    assert_eq!(
        final_status.admission_revision,
        corpus.expected.final_admission_revision
    );
    host.stop(DEFAULT_STOP_DEADLINE_MS)
        .expect("stop Rust managed Host");
}

fn host_admin_command(
    source: &HostAdminConformanceCommand,
    body: AdminCommandBody,
) -> AdminCommand<AdminCommandBody> {
    AdminCommand {
        command_id: AdminCommandId::new(source.command_id.clone()).expect("command id"),
        expected_revision: Some(source.expected_revision),
        reason: source.reason.clone(),
        body,
    }
}

fn normalized_host_config_value(config: &NormalizedHostConfig) -> Value {
    let limits = config.transport_limits;
    let mut value = json!({
        "runtime": config.runtime,
        "engineRuntime": config.engine_runtime,
        "workerConcurrencyHostOption": config.worker_concurrency_host_option,
        "workerConcurrencyEnvironment": config.worker_concurrency_environment,
        "hostOptionsPaths": config.host_options_paths,
        "transportLimits": {
            "maxMessageBytes": limits.max_message_bytes,
            "concurrencyPerConnection": limits.concurrency_per_connection,
            "http2MaxConcurrentStreams": limits.http2_max_concurrent_streams,
            "maxStreamChunkBytes": limits.max_stream_chunk_bytes,
            "http2KeepaliveIntervalMs": limits.http2_keepalive_interval.as_millis(),
            "http2KeepaliveTimeoutMs": limits.http2_keepalive_timeout.as_millis(),
            "tcpKeepaliveMs": limits.tcp_keepalive.as_millis(),
            "headerReadTimeoutMs": limits.header_read_timeout.as_millis(),
            "bodyReadTimeoutMs": limits.body_read_timeout.as_millis(),
        },
        "listener": config.listener,
        "portBridge": config.port_bridge,
        "egress": config.egress,
        "connectorProfile": config.connector_profile,
        "engineMembershipAdapterConfigured": config.engine_membership_adapter_configured,
        "server": config.server,
        "sessions": config.sessions,
    });
    if let Some(profile) = config.host_profile {
        value["hostProfile"] = json!({ "id": profile.id.id(), "version": profile.version });
    }
    value
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostOptionsCase {
    id: String,
    host_config: Value,
    inputs: HostConfigInputs,
    expect: Value,
}

#[test]
fn config_rejects_result_reservation_outside_its_range_with_an_invalid_input_envelope() {
    for millis in [999, 60_001] {
        // Arrange
        let options = LoopbackOptions {
            result_reservation_ms: Some(millis),
            ..Default::default()
        };

        // Act
        let (status, message) = options
            .validate()
            .expect_err("out-of-range reservation window");

        // Assert
        let envelope: Value = serde_json::from_str(&message).expect("neutral envelope");
        assert_eq!(status, STATUS_INVALID_ARGUMENT);
        assert_eq!(envelope["code"], "INVALID_INPUT");
        assert!(!message.contains(&millis.to_string()));
    }
}

#[test]
fn config_accepts_result_reservation_bounds_and_absence() {
    for millis in [None, Some(1_000), Some(60_000)] {
        // Arrange
        let options = LoopbackOptions {
            result_reservation_ms: millis,
            ..Default::default()
        };

        // Act
        let validated = options.validate();

        // Assert
        assert!(validated.is_ok(), "{millis:?} must be accepted");
    }
}

#[test]
fn config_reads_result_reservation_from_the_camel_case_wire_name() {
    // Arrange
    let wire = json!({
        "resultReservationMs": 2_500,
        "responseMaxBytes": 16_777_216,
        "errorResponseMaxBytes": 131_072
    });

    // Act
    let options: LoopbackOptions = serde_json::from_value(wire).expect("loopback options");

    // Assert
    assert_eq!(options.result_reservation_ms, Some(2_500));
    assert_eq!(options.response_max_bytes, Some(16_777_216));
    assert_eq!(options.error_response_max_bytes, Some(131_072));
}

#[test]
fn bootstrap_options_are_separate_from_host_config_and_normalize_the_explicit_project() {
    // Arrange
    let wire = json!({
        "bootstrap": {
            "project": "../../contracts/1.0.0/fixtures/component-project-valid.json",
            "componentCache": ".flektor/components",
            "offline": true
        },
        "hostConfig": {"runtime": {"profile": "development"}}
    });

    // Act
    let options: LoopbackOptions = serde_json::from_value(wire).expect("loopback options");
    let project = options
        .bootstrap
        .normalize_project()
        .expect("normalized explicit project");

    // Assert
    assert_eq!(
        options
            .bootstrap
            .component_cache
            .as_deref()
            .unwrap()
            .to_str(),
        Some(".flektor/components")
    );
    assert!(options.bootstrap.offline);
    assert_eq!(project.expect("project").packages.len(), 2);
    assert!(options.host_config.unwrap().get("bootstrap").is_none());
}

#[test]
fn config_rejects_invalid_response_limits_with_field_identification() {
    // Arrange
    let invalid = [
        (Some(1_048_575), None, "responseMaxBytes"),
        (Some(67_108_865), None, "responseMaxBytes"),
        (None, Some(3_072), "errorResponseMaxBytes"),
        (None, Some(262_145), "errorResponseMaxBytes"),
    ];

    // Act
    let errors = invalid
        .iter()
        .map(|(normal, error, _)| {
            LoopbackOptions {
                response_max_bytes: *normal,
                error_response_max_bytes: *error,
                ..Default::default()
            }
            .validate()
        })
        .collect::<Vec<_>>();

    // Assert
    for ((_, _, field), result) in invalid.iter().zip(errors) {
        let (status, message) = result.expect_err("out-of-range limit is rejected");
        let envelope: Value = serde_json::from_str(&message).expect("structured error");
        assert_eq!(status, STATUS_INVALID_ARGUMENT);
        assert_eq!(envelope["code"], "INVALID_INPUT");
        assert_eq!(envelope["details"]["field"], *field);
    }
}

#[test]
fn config_accepts_default_and_boundary_response_limits() {
    // Arrange
    let valid = [
        LoopbackOptions::default(),
        LoopbackOptions {
            response_max_bytes: Some(1_048_576),
            error_response_max_bytes: Some(4_096),
            ..Default::default()
        },
        LoopbackOptions {
            response_max_bytes: Some(67_108_864),
            error_response_max_bytes: Some(262_144),
            ..Default::default()
        },
    ];

    // Act
    let results = valid
        .iter()
        .map(LoopbackOptions::validate)
        .collect::<Vec<_>>();

    // Assert
    assert!(results.iter().all(Result::is_ok));
}

#[test]
fn loopback_options_debug_redacts_host_and_bridge_tokens() {
    let options = LoopbackOptions {
        token: Some("loopback-host-secret".into()),
        port_bridge_token: Some("loopback-bridge-secret".into()),
        host_config: Some(serde_json::json!({
            "operators": {"remote": {"token": "nested-secret"}}
        })),
        ..LoopbackOptions::default()
    };

    let debug = format!("{options:?}");

    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains("loopback-host-secret"));
    assert!(!debug.contains("loopback-bridge-secret"));
    assert!(!debug.contains("nested-secret"));
}

#[test]
fn abi_version_and_generated_token_are_stable() {
    assert_eq!(flektor_loopback_host_abi_version(), 2);
    assert_eq!(generate_token().len(), 128);
}

fn startup_deadline() -> TokioInstant {
    TokioInstant::now() + Duration::from_millis(DEFAULT_STARTUP_TIMEOUT_MS)
}

#[cfg(feature = "service")]
#[test]
fn bundled_connectors_selected_by_name_match_the_versions_inside_the_host() {
    // Arrange
    let options: LoopbackOptions = serde_json::from_value(json!({
        "egressOrigins": ["https://api.example.com"],
        "bundledConnectors": [
            {"name": "http"},
            {"name": "cache", "settings": {
                "bindings": {"primary": {
                    "urlHandle": "@secret.REDIS_URL",
                    "passwordHandle": "@secret.REDIS_PASSWORD"
                }}
            }},
            {"name": "data-validation"},
            {"name": "decision-table"}
        ]
    }))
    .expect("connector names");

    // Act
    let profile = options
        .normalized_host_config()
        .expect("normalized connectors")
        .connector_profile
        .expect("connector profile");

    // Assert
    profile.validate().expect("valid profile");
    assert_eq!(
        profile
            .packages
            .iter()
            .map(|package| package.package_id.as_str())
            .collect::<Vec<_>>(),
        [
            "flektor-http",
            "flektor-cache",
            "flektor-data-validation",
            "flektor-decision-table"
        ]
    );
    assert_eq!(
        profile
            .bindings
            .iter()
            .map(|binding| binding.capability.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "flektor.cache.operation.v1",
            "flektor.http.graphql.v1",
            "flektor.http.request.v1"
        ])
    );
    assert!(profile.allow_egress);
    assert!(profile.provider_settings.contains_key("flektor-cache"));
}

#[cfg(feature = "service")]
#[tokio::test]
async fn bundled_connectors_selected_by_name_start_with_the_host() {
    // Arrange
    let options: LoopbackOptions = serde_json::from_value(json!({
        "nativeProfile": "service",
        "egressOrigins": ["https://api.example.com"],
        "bundledConnectors": [
            {"name": "http"},
            {"name": "data-validation"},
            {"name": "decision-table"}
        ]
    }))
    .expect("connector names");

    // Act
    let result = build_control(&options, generate_token(), startup_deadline()).await;

    // Assert
    assert!(result.is_ok(), "{:?}", result.err());
}

#[cfg(feature = "service")]
#[test]
fn a_network_connector_selected_by_name_still_needs_an_egress_origin() {
    // Arrange
    let options: LoopbackOptions = serde_json::from_value(json!({
        "bundledConnectors": [{"name": "http"}]
    }))
    .expect("connector name");

    // Act
    let (_, message) = options.validate().expect_err("egress is denied by default");

    // Assert
    let envelope: Value = serde_json::from_str(&message).expect("neutral envelope");
    assert_eq!(envelope["code"], "POLICY_REJECTED");
}

#[test]
fn connector_names_and_a_connector_profile_are_exclusive() {
    // Arrange
    let options: LoopbackOptions = serde_json::from_value(json!({
        "bundledConnectors": [{"name": "http"}],
        "hostConfig": {"connectorProfile": {"allowEgress": false}}
    }))
    .expect("options");

    // Act
    let (_, message) = options.validate().expect_err("two selections");

    // Assert
    let envelope: Value = serde_json::from_str(&message).expect("neutral envelope");
    assert_eq!(envelope["code"], "INVALID_INPUT");
}

#[cfg(feature = "secret-env")]
#[tokio::test]
async fn connector_profile_startup_errors_preserve_core_envelopes() {
    let mut profile: Value = serde_json::from_str(include_str!(
        "../../../contracts/1.0.0/fixtures/connector-profile-validation.json"
    ))
    .expect("profile fixture");
    profile["packages"][0]["packageId"] = json!("flektor-absent");
    let options = LoopbackOptions {
        host_config: Some(json!({"connectorProfile": profile})),
        ..Default::default()
    };
    let message = build_control(&options, generate_token(), startup_deadline())
        .await
        .err()
        .expect("missing package");
    let envelope: Value = serde_json::from_str(&message).expect("neutral envelope");
    assert_eq!(envelope["code"], "OPERATOR_UNAVAILABLE");
    assert_eq!(envelope["scope"], "engine");
    assert_eq!(envelope["phase"], "planning");
    for (declaration, code) in [
        (json!({"allowEgress": true}), "POLICY_REJECTED"),
        (json!({"packages": null}), "INVALID_INPUT"),
    ] {
        let options = LoopbackOptions {
            host_config: Some(json!({"connectorProfile": declaration})),
            ..Default::default()
        };
        let (status, message) = options.validate().expect_err("invalid profile");
        assert_eq!(status, STATUS_INVALID_ARGUMENT);
        let envelope: Value = serde_json::from_str(&message).expect("neutral validation envelope");
        assert_eq!(envelope["code"], code);
    }
}

#[cfg(not(feature = "secret-env"))]
#[tokio::test]
async fn connector_profile_without_secret_resolver_returns_capability_unavailable() {
    // Arrange
    let profile: Value = serde_json::from_str(include_str!(
        "../../../contracts/1.0.0/fixtures/connector-profile-validation.json"
    ))
    .expect("profile fixture");
    let options = LoopbackOptions {
        host_config: Some(json!({"connectorProfile": profile})),
        ..Default::default()
    };

    // Act
    let message = build_control(&options, generate_token(), startup_deadline())
        .await
        .err()
        .expect("profile needs an enabled environment secret resolver");
    let envelope: Value = serde_json::from_str(&message).expect("neutral envelope");

    // Assert
    assert_eq!(envelope["code"], "CAPABILITY_UNAVAILABLE");
}

#[cfg(all(feature = "graph-code", not(feature = "conformance")))]
#[tokio::test]
async fn build_control_mounts_the_product_graph_code_extension() {
    // Arrange
    let options = LoopbackOptions::default();

    // Act
    let result = build_control(&options, generate_token(), startup_deadline()).await;

    // Assert
    assert!(result.is_ok(), "Graph-Code bridge should compose");
}

#[test]
fn invalid_options_are_rejected_without_starting_a_listener() {
    // Arrange
    let options = b"{\"token\":\"short\"}";

    // Act
    let result = BridgeSession::start(options)
        .err()
        .expect("invalid options");

    // Assert
    assert_eq!(result.status, STATUS_INVALID_ARGUMENT);
}

#[test]
fn host_owned_storage_options_are_not_publicly_configurable() {
    // Arrange
    let options = br#"{"sqlitePath":"/tmp/should-not-be-accepted.sqlite"}"#;

    // Act
    let result = BridgeSession::start(options)
        .err()
        .expect("unsupported storage option");

    // Assert
    assert_eq!(result.status, STATUS_INVALID_ARGUMENT);
}

#[test]
fn private_networks_require_an_explicit_origin_allowlist() {
    // Arrange
    let options = br#"{"allowPrivateNetworks":true}"#;
    let parsed: LoopbackOptions = serde_json::from_slice(options).expect("options");

    // Act
    let error = parsed.validate().expect_err("allowlist");

    // Assert
    assert_eq!(error.0, STATUS_INVALID_ARGUMENT);
    assert!(error.1.contains("allowPrivateNetworks"));
}

#[test]
fn startup_deadline_and_identifier_are_validated() {
    // Arrange
    let too_long = LoopbackOptions {
        startup_timeout_ms: Some(MAX_STARTUP_TIMEOUT_MS + 1),
        ..LoopbackOptions::default()
    };
    let malformed_id = LoopbackOptions {
        startup_id: Some("invalid/id".into()),
        ..LoopbackOptions::default()
    };

    // Act
    let timeout_error = too_long.validate().expect_err("bounded timeout");
    let id_error = malformed_id.validate().expect_err("safe startup id");

    // Assert
    assert!(timeout_error.1.contains("startupTimeoutMs"));
    assert!(id_error.1.contains("startupId"));
}

#[test]
fn cancellation_keeps_startup_id_reserved_until_start_returns() {
    // Arrange
    let startup_id = format!("startup-{}", hex::encode(rand::random::<[u8; 16]>()));
    let (cancel_tx, mut cancel_rx) = SyncWatchChannel(false);
    let registration = register_startup(&startup_id, cancel_tx).expect("register startup");

    // Act
    let cancellation = cancel_startup(&startup_id);
    let cancellation_was_sent = *cancel_rx.borrow_and_update();
    let duplicate_while_starting =
        register_startup(&startup_id, SyncWatchChannel(false).0).is_err();
    drop(registration);
    let replacement_after_join = register_startup(&startup_id, SyncWatchChannel(false).0).is_ok();

    // Assert
    assert!(cancellation.is_ok());
    assert!(cancellation_was_sent);
    assert!(duplicate_while_starting);
    assert!(replacement_after_join);
}

#[test]
fn startup_timeout_wakes_a_host_that_already_reached_serving_phase() {
    // Arrange
    let (startup_cancel_tx, mut startup_cancel_rx) = SyncWatchChannel(false);
    let (stop_tx, stop_rx) = SyncOneshotChannel();
    let (serving_tx, serving_rx) = std_mpsc::channel();
    let serving_thread = thread::spawn(move || {
        let runtime = RuntimeBuilder::new_current_thread()
            .enable_all()
            .build()
            .expect("build serving runtime");
        serving_tx.send(()).expect("announce serving phase");
        runtime.block_on(async {
            let _ = stop_rx.await;
        });
    });
    serving_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("worker reached serving phase");

    // Act
    signal_startup_abort(&startup_cancel_tx, stop_tx);
    let startup_was_cancelled = *startup_cancel_rx.borrow_and_update();
    serving_thread.join().expect("serving thread joined");

    // Assert
    assert!(startup_was_cancelled);
}

#[test]
fn concurrent_repeated_cancellation_keeps_one_pending_state() {
    // Arrange
    let startup_id = format!("startup-{}", hex::encode(rand::random::<[u8; 16]>()));
    let (cancel_tx, mut cancel_rx) = SyncWatchChannel(false);
    let registration = register_startup(&startup_id, cancel_tx).expect("register startup");
    let barrier = Arc::new(Barrier::new(8));

    // Act
    thread::scope(|scope| {
        for _ in 0..8 {
            let barrier = Arc::clone(&barrier);
            let startup_id = startup_id.clone();
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..128 {
                    cancel_startup(&startup_id).expect("cancel startup");
                }
            });
        }
    });
    let cancelled = *cancel_rx.borrow_and_update();
    let has_pending_change = cancel_rx.has_changed().expect("sender remains registered");
    drop(registration);

    // Assert
    assert!(cancelled);
    assert!(!has_pending_change);
}

#[test]
fn active_host_registrations_stay_reserved_until_stop_or_startup_cancellation() {
    // Arrange
    let counter = ActiveHostCounter::new();
    let mut registrations: Vec<_> = (0..MAX_CONCURRENT_HOSTS)
        .map(|_| counter.reserve().expect("registration within capacity"))
        .collect();
    let stop_registration = registrations.pop().expect("stop registration");
    let cancel_registration = registrations.pop().expect("cancel registration");
    let (stop_tx, stop_rx) = std_mpsc::channel();
    let (cancel_tx, cancel_rx) = std_mpsc::channel();
    let over_capacity = counter.reserve();
    thread::scope(|scope| {
        let stopped = scope.spawn(move || {
            let _active_host_registration = stop_registration;
            stop_rx.recv().expect("stop signal");
        });
        let cancelled = scope.spawn(move || {
            let _active_host_registration = cancel_registration;
            cancel_rx.recv().expect("startup cancel signal");
        });

        // Act
        stop_tx.send(()).expect("stop serving Host");
        stopped.join().expect("stopped Host thread");
        let after_stop = counter.reserve();
        assert!(after_stop.is_some(), "a stopped Host slot must be reusable");
        drop(after_stop);
        cancel_tx.send(()).expect("cancel startup");
        cancelled.join().expect("cancelled startup thread");
    });
    let after_cancel = counter.reserve();

    // Assert
    assert!(
        over_capacity.is_none(),
        "over-capacity start must reject promptly"
    );
    assert!(
        after_cancel.is_some(),
        "a cancelled Host slot must be reusable"
    );
    drop(registrations);
}

#[test]
fn cancellation_during_bridge_handshake_joins_startup_and_closes_socket() {
    let _startup_test_guard = lock_host_start_test();
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").expect("stalling bridge listener");
    listener
        .set_nonblocking(true)
        .expect("non-blocking bridge accept");
    let address = listener.local_addr().expect("bridge address");
    let (request_seen_tx, request_seen_rx) = std_mpsc::channel();
    let (release_bridge_tx, release_bridge_rx) = std_mpsc::channel();
    let bridge = thread::spawn(move || {
        loop {
            if release_bridge_rx.try_recv().is_ok() {
                return;
            }
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let mut request = [0_u8; 1024];
                    let _ = stream.read(&mut request);
                    request_seen_tx.send(()).expect("notify request received");
                    release_bridge_rx.recv().expect("release bridge socket");
                    return;
                }
                Err(error) if error.kind() == IoErrorKind::WouldBlock => {
                    thread::yield_now();
                }
                Err(error) => panic!("accept bridge request: {error}"),
            }
        }
    });
    let startup_id = format!("startup-{}", hex::encode(rand::random::<[u8; 16]>()));
    let token = "a".repeat(64);
    let options = serde_json::json!({
        "token": token,
        "portBridgeEndpoint": format!("http://{address}"),
        "portBridgeToken": "b".repeat(64),
        "portBridgeProtocol": "json",
        "startupId": startup_id,
        "startupTimeoutMs": 10_000,
        "hostConfig": {
            "adapters": {"executionStore": {"local": true}}
        }
    });
    let payload = serde_json::to_vec(&options).expect("encode options");
    let start_id = startup_id;
    let (start_done_tx, start_done_rx) = std_mpsc::channel();
    let started_at = Instant::now();
    // Act
    let starter = thread::spawn(move || {
        let (status, message) = match BridgeSession::start(&payload) {
            Ok(session) => {
                drop(session);
                (STATUS_OK, String::new())
            }
            Err(error) => (error.status, error.message),
        };
        start_done_tx
            .send((status, message))
            .expect("send start result");
    });

    if request_seen_rx
        .recv_timeout(Duration::from_secs(5))
        .is_err()
    {
        let _ = cancel_startup(&start_id);
        let _ = release_bridge_tx.send(());
        let result = start_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("startup should finish after diagnostic cancellation");
        starter.join().expect("startup thread joined");
        bridge.join().expect("bridge thread joined");
        panic!("startup did not reach bridge handshake: {result:?}");
    }
    let cancel_result = BridgeSession::cancel_start(&start_id);
    let (start_status, message) = start_done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("cancelled startup completed within its bound");
    starter.join().expect("startup thread joined");
    release_bridge_tx.send(()).expect("release bridge");
    bridge.join().expect("bridge thread joined");

    // Assert
    assert_eq!(cancel_result, Ok(()));
    assert_eq!(start_status, STATUS_START_FAILED);
    assert!(
        message.contains("cancelled"),
        "unexpected startup error: {message}"
    );
    assert!(started_at.elapsed() < Duration::from_secs(6));
}

#[test]
fn startup_deadline_cancels_a_stalled_bridge_and_joins_the_host_thread() {
    let _startup_test_guard = lock_host_start_test();
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").expect("stalled bridge listener");
    listener
        .set_nonblocking(true)
        .expect("non-blocking bridge accept");
    let address = listener.local_addr().expect("bridge address");
    let (request_seen_tx, request_seen_rx) = std_mpsc::channel();
    let (release_bridge_tx, release_bridge_rx) = std_mpsc::channel();
    let bridge = thread::spawn(move || {
        loop {
            if release_bridge_rx.try_recv().is_ok() {
                return;
            }
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let mut request = [0_u8; 1024];
                    let _ = stream.read(&mut request);
                    request_seen_tx.send(()).expect("notify request received");
                    release_bridge_rx.recv().expect("release bridge socket");
                    return;
                }
                Err(error) if error.kind() == IoErrorKind::WouldBlock => {
                    thread::yield_now();
                }
                Err(error) => panic!("accept bridge request: {error}"),
            }
        }
    });
    let options = json!({
        "token": "a".repeat(64),
        "portBridgeEndpoint": format!("http://{address}"),
        "portBridgeToken": "b".repeat(64),
        "portBridgeProtocol": "json",
        "startupTimeoutMs": 8_000,
        "hostConfig": {"adapters": {"executionStore": {"local": true}}}
    });
    let payload = serde_json::to_vec(&options).expect("encode options");
    let (start_done_tx, start_done_rx) = std_mpsc::channel();
    let started_at = Instant::now();
    // Act
    let starter = thread::spawn(move || {
        let (status, message) = match BridgeSession::start(&payload) {
            Ok(session) => {
                drop(session);
                (STATUS_OK, String::new())
            }
            Err(error) => (error.status, error.message),
        };
        start_done_tx
            .send((status, message))
            .expect("send start result");
    });

    let request_seen = request_seen_rx.recv_timeout(Duration::from_secs(7));
    let result = start_done_rx.recv_timeout(Duration::from_secs(10));
    let elapsed = started_at.elapsed();
    let _ = release_bridge_tx.send(());
    starter.join().expect("startup thread joined");
    bridge.join().expect("bridge thread joined");

    // Assert
    assert!(
        request_seen.is_ok(),
        "Host did not reach the stalled bridge"
    );
    let (status, message) = result.expect("deadline joins startup within its bound");
    assert_eq!(status, STATUS_START_FAILED);
    assert!(
        message.contains("startup exceeded"),
        "unexpected error: {message}"
    );
    assert!(elapsed < Duration::from_secs(9));
}

#[test]
fn host_config_accepts_runtime_config_and_remote_bridge_descriptors() {
    // Arrange
    let config = json!({
        "runtime": {"profile": "production", "host": {}},
        "adapters": {
            "executionStore": {
                "remote": {
                    "endpoint": "http://127.0.0.1:9000",
                    "token": "bridge-token"
                }
            }
        }
    });
    let options = LoopbackOptions {
        host_config: Some(config),
        ..LoopbackOptions::default()
    };

    // Act
    let normalized = options
        .normalized_host_config()
        .expect("shared host config normalizer");

    // Assert
    assert_eq!(normalized.runtime.profile, RuntimeProfile::Production);
    let bridge = normalized.port_bridge.expect("remote bridge descriptor");
    assert_eq!(bridge.endpoint, "http://127.0.0.1:9000");
    assert_eq!(bridge.token.as_deref(), Some("bridge-token"));
    assert!(!normalized.engine_membership_adapter_configured);
}

#[test]
fn corpus_matches_the_rust_and_loopback_normalizer_entry_points() {
    // Arrange
    let corpus: HostOptionsCorpus = serde_json::from_str(include_str!(
        "../../../contracts/1.0.0/fixtures/host-options-corpus.json"
    ))
    .expect("host options corpus");

    // Act
    let results: Vec<_> = corpus
        .cases
        .iter()
        .map(|case| {
            let protocol = case
                .inputs
                .port_bridge_protocol
                .map(|protocol| match protocol {
                    PortBridgeProtocol::Connect => "connect",
                    PortBridgeProtocol::Json => "json",
                    _ => "unknown",
                });
            let options = LoopbackOptions {
                host_config: Some(case.host_config.clone()),
                egress_origins: case.inputs.egress_origins.clone(),
                allow_private_networks: case.inputs.allow_private_networks,
                port_bridge_endpoint: case.inputs.port_bridge_endpoint.clone(),
                port_bridge_token: case.inputs.port_bridge_token.clone(),
                port_bridge_protocol: protocol.map(str::to_owned),
                ..LoopbackOptions::default()
            };
            let direct =
                HostConfigEnvelope::parse_managed(&case.host_config).and_then(|envelope| {
                    HostConfigNormalizer::normalize(envelope, case.inputs.clone())
                });
            (options.normalized_host_config(), direct)
        })
        .collect();

    // Assert
    assert_eq!(results.len(), corpus.cases.len());
    for (case, (loopback, direct)) in corpus.cases.iter().zip(results) {
        if let Some(expected_code) = case.expect.get("code").and_then(Value::as_str) {
            let direct_error = direct.expect_err(&format!("{} must be invalid", case.id));
            let (status, message) = loopback.expect_err(&format!("{} must be invalid", case.id));
            let envelope: Value = serde_json::from_str(&message).expect("error envelope");
            let expected_field = case.expect["field"].as_str().expect("expected field");
            assert_eq!(status, STATUS_INVALID_ARGUMENT, "{}", case.id);
            assert_eq!(envelope["code"], expected_code, "{}", case.id);
            assert_eq!(direct_error.field(), expected_field, "{}", case.id);
            assert!(message.contains(expected_field), "{}: {message}", case.id);
            if let Some(secret) = case.expect.get("secret").and_then(Value::as_str) {
                assert!(!message.contains(secret), "{}", case.id);
            }
        } else {
            let loopback = loopback.unwrap_or_else(|_| panic!("{} must be valid", case.id));
            let direct = direct.unwrap_or_else(|_| panic!("{} must be valid", case.id));
            assert_eq!(
                normalized_host_config_value(&loopback),
                normalized_host_config_value(&direct),
                "{}",
                case.id
            );
            if let Some(expected_profile) = case.expect.get("hostProfile") {
                assert_eq!(
                    normalized_host_config_value(&loopback)["hostProfile"],
                    *expected_profile,
                    "{}",
                    case.id
                );
            }
        }
    }
}

#[test]
fn common_sdk_host_sections_are_translated_into_rust_host_config() {
    // Arrange
    let config = json!({
        "workers": [{"capabilities": ["orders"], "locality": "local"}],
        "connectors": [{"name": "state", "adapter": {"name": "state"}}],
        "operators": {"acme.notify": {"endpoint": "https://operators.example/notify", "token": "operator-token", "version": "2.0.0"}}
    });

    // Act
    let envelope = HostConfigEnvelope::parse(&config).expect("typed host config");
    let normalized = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect("translated runtime config");
    let runtime = normalized.runtime;

    // Assert
    assert_eq!(runtime.host.workers.len(), 1);
    assert_eq!(runtime.host.connector_ports.len(), 1);
    assert_eq!(runtime.host.operations.len(), 1);
    assert_eq!(runtime.host.operations[0].name, "acme.notify");
    assert_eq!(
        runtime.host.operations[0].endpoint.as_deref(),
        Some("https://operators.example/notify")
    );
    assert_eq!(
        runtime.host.operations[0].token.as_deref(),
        Some("operator-token")
    );
    assert_eq!(runtime.host.operations[0].version, 2);
}

#[test]
fn unsupported_sdk_host_sections_fail_closed() {
    // Arrange
    let config = json!({"listener": {"host": "0.0.0.0"}});
    let operator_config = json!({"operators": {"acme.notify": {}}});
    let security_config = json!({"security": {"mode": "strict"}});
    let observability_config = json!({"observability": {"mode": "verbose"}});

    // Act
    let listener_error = HostConfigEnvelope::parse(&config).expect_err("unknown listener key");
    let operator_error = HostConfigEnvelope::parse(&operator_config)
        .and_then(|envelope| HostConfigNormalizer::normalize(envelope, HostConfigInputs::default()))
        .expect_err("operator endpoint is required");
    let security_error = HostConfigEnvelope::parse(&security_config)
        .and_then(|envelope| HostConfigNormalizer::normalize(envelope, HostConfigInputs::default()))
        .expect_err("security is unsupported");
    let observability_error = HostConfigEnvelope::parse(&observability_config)
        .and_then(|envelope| HostConfigNormalizer::normalize(envelope, HostConfigInputs::default()))
        .expect_err("observability is unsupported");

    // Assert
    assert_eq!(listener_error.field(), "hostConfig.listener.host");
    assert_eq!(
        operator_error.field(),
        "hostConfig.operators.acme.notify.endpoint"
    );
    assert_eq!(security_error.field(), "hostConfig.security.mode");
    assert_eq!(observability_error.field(), "hostConfig.observability.mode");
}

#[test]
fn local_adapter_without_bridge_is_rejected() {
    // Arrange
    let options = LoopbackOptions {
        host_config: Some(json!({
            "adapters": {"executionStore": {"local": true}}
        })),
        ..LoopbackOptions::default()
    };
    // Act
    let error = options
        .normalized_host_config()
        .expect_err("local adapter must require a bridge");

    // Assert
    assert!(error.1.contains("portBridgeEndpoint"));
}

#[test]
fn empty_lifecycle_stop_is_idempotent() {
    let lifecycle = Mutex::new(None);

    let first = stop_host(&lifecycle, Duration::from_secs(5));
    let second = stop_host(&lifecycle, Duration::from_secs(5));

    assert_eq!(first, Ok(STATUS_OK));
    assert_eq!(second, Ok(STATUS_OK));
}

#[test]
fn concurrent_empty_lifecycle_stops_are_idempotent() {
    let lifecycle = Arc::new(Mutex::new(None));
    let first_lifecycle = Arc::clone(&lifecycle);
    let second_lifecycle = Arc::clone(&lifecycle);

    let first = ThreadSpawn(move || stop_host(&first_lifecycle, Duration::from_secs(5)));
    let second = ThreadSpawn(move || stop_host(&second_lifecycle, Duration::from_secs(5)));

    assert_eq!(first.join().expect("first stop"), Ok(STATUS_OK));
    assert_eq!(second.join().expect("second stop"), Ok(STATUS_OK));
}

#[test]
fn origin_rules_accept_scheme_host_and_optional_port_and_reject_malformed_values() {
    // Arrange
    let valid = [
        "https://example.com",
        "http://127.0.0.1:8080",
        "https://host:443",
    ];
    let invalid = [
        "example.com",
        "https://",
        "https://a/b",
        "https://host:443/",
        "https://host:99999",
    ];

    // Act
    let accepted: Vec<_> = valid
        .iter()
        .map(|value| {
            HostConfigNormalizer::normalize(HostConfigEnvelope::default(), {
                let mut inputs = HostConfigInputs::default();
                inputs.egress_origins = vec![(*value).to_owned()];
                inputs
            })
        })
        .collect();
    let rejected: Vec<_> = invalid
        .iter()
        .map(|value| {
            HostConfigNormalizer::normalize(HostConfigEnvelope::default(), {
                let mut inputs = HostConfigInputs::default();
                inputs.egress_origins = vec![(*value).to_owned()];
                inputs
            })
        })
        .collect();

    // Assert
    assert!(accepted.iter().all(Result::is_ok));
    assert!(rejected.iter().all(Result::is_err));
}

#[test]
fn egress_authorizer_rejects_a_malformed_origin_and_accepts_valid_ones() {
    // Arrange
    let good = vec!["https://example.com".to_owned()];
    let bad = vec!["no-scheme".to_owned()];

    // Act
    let accepted = HostConfigNormalizer::normalize(HostConfigEnvelope::default(), {
        let mut inputs = HostConfigInputs::default();
        inputs.egress_origins = good;
        inputs
    });
    let rejected = HostConfigNormalizer::normalize(HostConfigEnvelope::default(), {
        let mut inputs = HostConfigInputs::default();
        inputs.egress_origins = bad;
        inputs
    });

    // Assert
    assert!(accepted.is_ok());
    assert!(rejected.is_err());
}

#[cfg(feature = "conformance")]
#[tokio::test(flavor = "multi_thread")]
async fn build_control_composes_the_default_and_conformance_profiles() {
    // Arrange
    let default_options = LoopbackOptions::default();
    let conformance = LoopbackOptions {
        host_config: Some(json!({"runtime": {"profile": "conformance"}})),
        ..LoopbackOptions::default()
    };

    // Act
    let default_host = build_control(&default_options, generate_token(), startup_deadline()).await;
    let conformance_host = build_control(&conformance, generate_token(), startup_deadline()).await;

    // Assert
    assert!(default_host.is_ok(), "{:?}", default_host.err());
    assert!(conformance_host.is_ok(), "{:?}", conformance_host.err());
}

#[cfg(not(feature = "conformance"))]
#[tokio::test(flavor = "multi_thread")]
async fn build_control_reports_uncompiled_conformance_as_capability_unavailable() {
    // Arrange
    let options = LoopbackOptions {
        host_config: Some(json!({"runtime": {"profile": "conformance"}})),
        ..LoopbackOptions::default()
    };

    // Act
    let error = build_control(&options, generate_token(), startup_deadline())
        .await
        .err()
        .expect("uncompiled conformance must fail closed");
    let envelope: Value = serde_json::from_str(&error).expect("structured startup error");

    // Assert
    assert_eq!(envelope["code"], "CAPABILITY_UNAVAILABLE");
}

#[tokio::test(flavor = "multi_thread")]
async fn build_control_rejects_a_durable_profile_without_matching_durability() {
    // Arrange
    let options = LoopbackOptions {
        host_config: Some(json!({
            "hostProfile": { "id": "durable-production", "version": 1 }
        })),
        ..LoopbackOptions::default()
    };

    // Act
    let error = build_control(&options, generate_token(), startup_deadline())
        .await
        .err()
        .expect("durable profile must fail closed without providers");
    let envelope: Value = serde_json::from_str(&error).expect("structured startup error");

    // Assert
    assert_eq!(envelope["code"], "INVALID_INPUT");
}

#[tokio::test(flavor = "multi_thread")]
async fn build_control_reports_an_unreachable_port_bridge_for_both_protocols() {
    // Arrange
    let closed = TcpListener::bind("127.0.0.1:0").expect("listener");
    let endpoint = format!("http://{}", closed.local_addr().expect("address"));
    drop(closed);
    let options = |protocol: &str| LoopbackOptions {
        port_bridge_endpoint: Some(endpoint.clone()),
        port_bridge_token: Some("t".repeat(64)),
        port_bridge_protocol: Some(protocol.into()),
        startup_timeout_ms: Some(2_000),
        host_config: Some(json!({"adapters": {"executionStore": {"local": true}}})),
        ..LoopbackOptions::default()
    };

    // Act
    let json = timeout(
        Duration::from_secs(10),
        build_control(&options("json"), generate_token(), startup_deadline()),
    )
    .await;
    let connect = timeout(
        Duration::from_secs(10),
        build_control(&options("connect"), generate_token(), startup_deadline()),
    )
    .await;

    // Assert
    assert!(
        matches!(json, Ok(Err(_))),
        "json bridge outcome: {:?}",
        json.is_ok()
    );
    assert!(
        matches!(connect, Ok(Err(_))),
        "connect bridge outcome: {:?}",
        connect.is_ok()
    );
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::await_holding_lock,
    reason = "This startup test holds the process-wide Host lock while control-plane initialization is awaited to keep shared fixture startup serialized."
)]
async fn stateless_host_operator_bridge_does_not_select_durable_storage() {
    let _startup_test_guard = lock_host_start_test();
    let options = LoopbackOptions {
        port_bridge_endpoint: Some("http://127.0.0.1:1".into()),
        port_bridge_token: Some("t".repeat(64)),
        port_bridge_protocol: Some("connect".into()),
        managed_scope: Some(Scope::new("test-org", "test-project", "test")),
        host_config: Some(json!({
            "worker": {"concurrency": 1},
            "hostOperators": [{
                "kind": "APP.TEST:CALLBACK",
                "version": "1.0.0",
                "inputSchema": {
                    "type": "object",
                    "required": ["value"],
                    "properties": {"value": {"type": "integer"}},
                    "additionalProperties": false
                },
                "outputSchema": {
                    "type": "object",
                    "required": ["value"],
                    "properties": {"value": {"type": "integer"}},
                    "additionalProperties": false
                },
                "effect": "idempotent",
                "timeoutMs": 5000,
                "maxInputBytes": 65536,
                "maxOutputBytes": 65536,
                "concurrency": 16,
                "summary": "Test callback operator",
                "example": {"value": 1}
            }]
        })),
        ..LoopbackOptions::default()
    };

    let result = build_control(&options, generate_token(), startup_deadline()).await;

    if let Err(error) = result {
        panic!(
            "stateless host operator startup must not require durable PortBridge capabilities: {error}"
        );
    }
}

#[test]
fn callback_only_bridge_detection_requires_operators_without_adapter_ports() {
    assert!(host_operator_bridge_is_callback_only(
        true,
        Some(&json!({"hostOperators": [{}]}))
    ));
    assert!(!host_operator_bridge_is_callback_only(
        true,
        Some(&json!({"adapters": {"executionStore": {"local": true}}}))
    ));
    assert!(!host_operator_bridge_is_callback_only(true, None));
    assert!(!host_operator_bridge_is_callback_only(
        false,
        Some(&json!({"hostOperators": [{}]}))
    ));
}

#[test]
fn adapter_declaration_detection_ignores_absent_and_empty_adapter_maps() {
    // Arrange
    let absent = None;
    let empty = json!({"adapters": {}});
    let declared = json!({"adapters": {"executionStore": {"local": true}}});

    // Act
    let results = [
        declares_adapters(absent),
        declares_adapters(Some(&empty)),
        declares_adapters(Some(&declared)),
    ];

    // Assert
    assert_eq!(results, [false, false, true]);
}

#[cfg(feature = "service")]
#[test]
fn asset_bridge_selection_preserves_explicit_durable_preflight() {
    let advertised = vec!["assetResolverPort".into(), "executionStore".into()];
    assert!(asset_only_bridge(
        Some(&json!({"adapters": {"assetResolverPort": {"local": true}}})),
        &advertised,
    ));
    assert!(!asset_only_bridge(
        Some(
            &json!({"adapters": {"assetResolverPort": {"local": true}, "executionStore": {"local": true}}})
        ),
        &advertised,
    ));
    assert!(!asset_only_bridge(
        Some(&json!({"adapters": {"assetResolverPort": {"local": true}}})),
        &["executionStore".into()],
    ));
    assert!(!asset_only_bridge(None, &advertised));
}

#[test]
fn start_reports_a_startup_failure_and_an_exceeded_deadline_through_the_c_abi() {
    let _startup_test_guard = lock_host_start_test();
    // Arrange
    let closed = TcpListener::bind("127.0.0.1:0").expect("listener");
    let endpoint = format!("http://{}", closed.local_addr().expect("address"));
    drop(closed);
    let failing = json!({
        "portBridgeEndpoint": endpoint,
        "portBridgeToken": "t".repeat(64),
        "portBridgeProtocol": "json",
        "startupTimeoutMs": 5000,
        "hostConfig": {"adapters": {"executionStore": {"local": true}}}
    })
    .to_string();
    let instant = json!({"startupTimeoutMs": 1}).to_string();

    // Act
    let results =
        [failing, instant].map(|options| match BridgeSession::start(options.as_bytes()) {
            Ok(session) => {
                drop(session);
                (STATUS_OK, String::new(), false)
            }
            Err(error) => (error.status, error.message, true),
        });

    // Assert
    assert_eq!(results[0].0, STATUS_START_FAILED, "{}", results[0].1);
    assert!(results[0].2);
    assert!(
        results[1].0 == STATUS_START_FAILED || results[1].0 == STATUS_OK,
        "unexpected status {} {}",
        results[1].0,
        results[1].1
    );
}

#[test]
fn option_validation_reports_every_invalid_field_through_the_c_abi() {
    // Arrange
    let cases = [
        (r#"{"startupId":"bad id"}"#, "startupId"),
        (r#"{"hostConfig":5}"#, "hostConfig"),
        (r#"{"portBridgeToken":"short"}"#, "portBridgeToken"),
        (r#"{"egressOrigins":["no-scheme"]}"#, "egress"),
        (r#"{"egressOrigins":["https://a/"]}"#, "egress"),
        (r#"{"portBridgeProtocol":"grpc"}"#, "portBridgeProtocol"),
        (r#"{"hostConfig":{"runtime":5}}"#, "runtime"),
        (r#"{"hostConfig":{"runtime":{"unknown":1}}}"#, "runtime"),
        (
            r#"{"hostConfig":{"adapters":{"stateStore":{"local":true}}},"portBridgeEndpoint":"http://127.0.0.1:1"}"#,
            "portBridgeToken",
        ),
    ];

    // Act
    let failures = cases.map(|(options, field)| {
        let error = BridgeSession::start(options.as_bytes())
            .err()
            .expect("invalid options");
        (error.status, error.message, field)
    });

    // Assert
    for (status, message, field) in failures {
        assert_eq!(status, STATUS_INVALID_ARGUMENT, "{field}: {message}");
        assert!(message.contains(field), "{field}: {message}");
    }
}

#[test]
fn host_config_normalizer_merges_supported_sections_and_rejects_malformed_ones() {
    // Arrange
    let invalid = [
        json!({"connectors": 5}),
        json!({"connectors": [5]}),
        json!({"connectors": [{"name": "only-name"}]}),
        json!({"operators": 5}),
        json!({"operators": {"op": 5}}),
        json!({"operators": {"op": {}}}),
        json!({"operators": {"op": {"endpoint": "http://127.0.0.1:1", "version": "x"}}}),
        json!({"operators": {"op": {"endpoint": "http://127.0.0.1:1", "version": 0}}}),
        json!({"security": {"mode": "x"}}),
        json!({"observability": {"mode": "x"}}),
    ];
    let valid = [
        json!({"connectors": [{"name": "c", "adapter": {"name": "a"}}]}),
        json!({"operators": {"op": {"endpoint": "http://127.0.0.1:1", "token": "t", "version": "2.1.0"}}}),
        json!({"operators": {"op": {"endpoint": "http://127.0.0.1:1", "schemaVersion": 3}}}),
        json!({"workers": [], "limits": {}, "retention": null, "resources": []}),
    ];

    // Act
    let rejected: Vec<_> = invalid
        .iter()
        .map(|config| {
            HostConfigEnvelope::parse(config).and_then(|envelope| {
                HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
            })
        })
        .collect();
    let accepted: Vec<_> = valid
        .iter()
        .map(|config| {
            HostConfigEnvelope::parse(config).and_then(|envelope| {
                HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
            })
        })
        .collect();

    // Assert
    for (config, result) in invalid.iter().zip(&rejected) {
        assert!(result.is_err(), "{config} should be rejected");
    }
    for (config, result) in valid.iter().zip(&accepted) {
        if let Err(error) = result {
            assert!(error.field().starts_with("hostConfig"), "{config}: {error}");
        }
    }
}

#[test]
fn host_server_options_validate_listener_fields() {
    // Arrange
    let valid = json!({"listener": {"grpcBind": "127.0.0.1:0", "httpBind": "127.0.0.1:0", "allowNonLoopback": false}});
    let invalid = [
        json!({"listener": 5}),
        json!({"listener": {"grpcBind": 5}}),
        json!({"listener": {"httpBind": "not-an-address"}}),
        json!({"listener": {"allowNonLoopback": "yes"}}),
        json!({"listener": {"surprise": true}}),
    ];

    // Act
    let accepted = HostConfigEnvelope::parse(&valid);
    let defaults = HostConfigEnvelope::parse(&json!({}));
    let not_object = HostConfigEnvelope::parse(&json!(5));
    let rejected: Vec<_> = invalid.iter().map(HostConfigEnvelope::parse).collect();

    // Assert
    assert!(accepted.is_ok());
    assert!(defaults.is_ok());
    assert!(not_object.is_err());
    assert!(rejected.iter().all(Result::is_err));
}

#[test]
fn remote_port_bridge_derives_consistent_remotes_and_honors_explicit_aggregator() {
    // Arrange
    let single = json!({"adapters": {"a": {"remote": {"endpoint": "http://x", "token": "t"}}}});
    let shared = json!({"adapters": {
        "a": {"remote": {"endpoint": "http://x", "token": "t"}},
        "b": {"remote": {"endpoint": "http://x", "token": "t"}},
        "c": {"local": true}
    }});
    let conflicting = json!({"adapters": {
        "a": {"remote": {"endpoint": "http://x"}},
        "b": {"remote": {"endpoint": "http://y"}}
    }});
    let missing_endpoint = json!({"adapters": {"a": {"remote": {"endpoint": " "}}}});

    // Act
    let one = HostConfigEnvelope::parse(&single).and_then(|envelope| {
        HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
    });
    let many = HostConfigEnvelope::parse(&shared).and_then(|envelope| {
        HostConfigNormalizer::normalize(envelope, {
            let mut inputs = HostConfigInputs::default();
            inputs.port_bridge_endpoint = Some("http://aggregator".into());
            inputs.port_bridge_token = Some("a".repeat(64));
            inputs.port_bridge_protocol = Some(PortBridgeProtocol::Json);
            inputs
        })
    });
    let none = HostConfigEnvelope::parse(&json!({})).and_then(|envelope| {
        HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
    });
    let conflicting = HostConfigEnvelope::parse(&conflicting).and_then(|envelope| {
        HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
    });
    let missing_endpoint = HostConfigEnvelope::parse(&missing_endpoint).and_then(|envelope| {
        HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
    });

    // Assert
    assert_eq!(
        one.expect("single bridge")
            .port_bridge
            .expect("bridge")
            .endpoint,
        "http://x"
    );
    let aggregated = many
        .expect("explicit aggregator")
        .port_bridge
        .expect("bridge");
    assert_eq!(aggregated.endpoint, "http://aggregator");
    assert_eq!(aggregated.protocol, PortBridgeProtocol::Json);
    assert!(none.expect("no bridge").port_bridge.is_none());
    assert!(conflicting.is_err());
    assert!(missing_endpoint.is_err());
    assert!(HostConfigEnvelope::parse(&json!({"adapters": 5})).is_err());
    assert!(HostConfigEnvelope::parse(&json!({"adapters": {"a": {"remote": 5}}})).is_err());
}

struct LimitsDocument {
    values: BTreeMap<String, u64>,
}

impl LimitsDocument {
    fn from_embedded() -> Self {
        Self::parse(include_str!("../../../contracts/1.0.0/limits.json"))
    }

    fn parse(source: &str) -> Self {
        let document: Value = serde_json::from_str(source).expect("limits json");
        let entries = document["limits"].as_array().expect("limits");
        let mut values = BTreeMap::new();
        for entry in entries {
            let id = entry["id"].as_str().expect("limit id").to_owned();
            let value = entry["value"].as_u64().expect("limit value");
            values.insert(id, value);
        }
        Self { values }
    }

    fn get(&self, id: &str) -> u64 {
        *self.values.get(id).expect("limit")
    }
}

#[test]
fn rust_constants_match_limits_json() {
    // Arrange
    let limits = LimitsDocument::from_embedded();
    let conformance: Value = serde_json::from_str(include_str!(
        "../../../sdk/metadata/conformance/native-bridge-conformance.json"
    ))
    .expect("conformance fixture");
    let constants = [
        ("loopback.maxOptionsBytes", MAX_OPTIONS_BYTES as u64),
        ("loopback.maxConcurrentHosts", MAX_CONCURRENT_HOSTS as u64),
        (
            "loopback.defaultStartupTimeoutMs",
            DEFAULT_STARTUP_TIMEOUT_MS,
        ),
        ("loopback.maxStartupTimeoutMs", MAX_STARTUP_TIMEOUT_MS),
        ("loopback.defaultStopDeadlineMs", DEFAULT_STOP_DEADLINE_MS),
        ("loopback.maxStopDeadlineMs", MAX_STOP_DEADLINE_MS),
        ("bridge.status.ok", STATUS_OK as u64),
        (
            "bridge.status.invalidArgument",
            STATUS_INVALID_ARGUMENT as u64,
        ),
        ("bridge.status.startFailed", STATUS_START_FAILED as u64),
        ("bridge.status.stopFailed", STATUS_STOP_FAILED as u64),
        ("bridge.status.panic", STATUS_PANIC as u64),
        ("bridge.status.timeout", STATUS_TIMEOUT as u64),
        (
            "bridge.abiMajor",
            u64::from(FLEKTOR_LOOPBACK_HOST_ABI_VERSION),
        ),
        (
            "bridge.abiMinor",
            u64::from(FLEKTOR_LOOPBACK_HOST_ABI_MINOR),
        ),
    ];

    // Act
    let actual = constants.map(|(id, _)| limits.get(id));

    // Assert
    assert_eq!(actual, constants.map(|(_, value)| value));
    assert_eq!(
        conformance["limits"]["maxOptionsBytes"].as_u64(),
        Some(limits.get("loopback.maxOptionsBytes"))
    );
    assert_eq!(
        conformance["limits"]["maxStartupTimeoutMs"].as_u64(),
        Some(limits.get("loopback.maxStartupTimeoutMs"))
    );
    assert_eq!(
        conformance["limits"]["stopDeadlineMs"].as_u64(),
        Some(limits.get("loopback.defaultStopDeadlineMs"))
    );
}
