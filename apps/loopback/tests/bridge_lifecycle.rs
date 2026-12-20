#[cfg(feature = "service")]
use axum::{Router, body::Bytes, http::StatusCode, routing::post, serve};
#[cfg(feature = "service")]
use flektor_provider_http as http_provider;
#[cfg(feature = "service")]
use flektor_sdk::plugins::api::{
    CapabilityDescriptor, CapabilityProviderIdentity, ConnectorPackagePin, ConnectorProfile,
    ConnectorProviderBinding,
};
#[cfg(feature = "service")]
use flektor_sdk::{ExecutionStatus, Flektor, FlektorConnection, Scope};
#[cfg(feature = "service")]
use serde_json::{Value, from_slice, from_value, json, to_value, to_vec};
#[cfg(feature = "service")]
use tokio::{net::TcpListener, runtime::Builder, spawn, sync::mpsc, time::timeout};

use std::net::{AddrParseError, IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use flektor_host_loopback::{
    BridgeFailure, BridgeInfo, BridgeSession, FLEKTOR_LOOPBACK_HOST_ABI_MINOR,
};

static HOST_START_TEST_LOCK: Mutex<()> = Mutex::new(());

#[expect(
    clippy::expect_used,
    reason = "Tests must stop with context if the process-wide Host startup fixture lock is poisoned."
)]
fn lock_host_start_test() -> MutexGuard<'static, ()> {
    HOST_START_TEST_LOCK
        .lock()
        .expect("lock loopback Host startup test")
}

struct BridgeEndpoint(String);

impl BridgeEndpoint {
    fn socket_addr(&self) -> Result<SocketAddr, AddrParseError> {
        self.0
            .strip_prefix("http://")
            .unwrap_or(&self.0)
            .trim_end_matches('/')
            .parse()
    }

    fn is_listening(&self) -> bool {
        self.socket_addr()
            .map(|address| TcpStream::connect_timeout(&address, Duration::from_millis(500)).is_ok())
            .unwrap_or(false)
    }

    fn is_loopback_ipv4(&self) -> bool {
        self.socket_addr()
            .map(|address| address.ip() == IpAddr::V4(Ipv4Addr::LOCALHOST))
            .unwrap_or(false)
    }
}

struct RunningHost {
    session: BridgeSession,
    endpoint: BridgeEndpoint,
    token: String,
}

impl RunningHost {
    fn start(options: &[u8]) -> Result<Self, BridgeFailure> {
        let session = BridgeSession::start(options)?;
        let endpoint = BridgeEndpoint(session.endpoint()?);
        let token = session.token()?;
        Ok(Self {
            session,
            endpoint,
            token,
        })
    }

    fn into_endpoint(self) -> BridgeEndpoint {
        let Self {
            session,
            endpoint,
            token: _,
        } = self;
        drop(session);
        endpoint
    }
}

#[test]
fn bridge_session_starts_exposes_endpoint_and_token_and_stops_twice() {
    let _startup_test_guard = lock_host_start_test();
    // Arrange
    let host = RunningHost::start(b"{}").expect("Host starts");
    let endpoint = &host.endpoint;
    let token = &host.token;
    let initially_listening = endpoint.is_listening();

    // Act
    let first_stop = host.session.stop(10_000);
    let second_stop = host.session.stop(10_000);
    let endpoint_after_stop = host.session.endpoint();
    let still_listening = endpoint.is_listening();

    // Assert
    assert!(endpoint.0.starts_with("http://127.0.0.1:"));
    assert_eq!(token.len(), 128);
    assert!(initially_listening);
    assert_eq!(first_stop, Ok(()));
    assert_eq!(second_stop, Ok(()));
    assert_eq!(
        endpoint_after_stop
            .expect_err("stopped Host rejects reads")
            .status,
        1
    );
    assert!(!still_listening);
}

#[test]
fn bridge_session_reads_fail_with_invalid_argument_after_stop() {
    let _startup_test_guard = lock_host_start_test();
    // Arrange
    let host = RunningHost::start(b"{}").expect("Host starts");
    host.session.stop(10_000).expect("Host stops");

    // Act
    let endpoint = host.session.endpoint();
    let token = host.session.token();

    // Assert
    assert_eq!(endpoint.expect_err("endpoint is unavailable").status, 1);
    assert_eq!(token.expect_err("token is unavailable").status, 1);
}

#[test]
fn three_bridge_sessions_run_independently() {
    let _startup_test_guard = lock_host_start_test();
    // Arrange
    let first = RunningHost::start(b"{}").expect("first Host starts");
    let second = RunningHost::start(b"{}").expect("second Host starts");
    let third = RunningHost::start(b"{}").expect("third Host starts");
    let endpoints = [&first.endpoint, &second.endpoint, &third.endpoint];

    // Act
    let listeners_started = endpoints.iter().all(|endpoint| endpoint.is_listening());
    let first_stop = first.session.stop(10_000);
    let second_still_listening = second.endpoint.is_listening();
    let second_stop = second.session.stop(10_000);
    let third_still_listening = third.endpoint.is_listening();
    let third_stop = third.session.stop(10_000);

    // Assert
    assert!(listeners_started);
    assert_ne!(first.endpoint.0, second.endpoint.0);
    assert_ne!(second.endpoint.0, third.endpoint.0);
    assert_eq!(first_stop, Ok(()));
    assert!(second_still_listening);
    assert_eq!(second_stop, Ok(()));
    assert!(third_still_listening);
    assert_eq!(third_stop, Ok(()));
    assert!(endpoints.iter().all(|endpoint| !endpoint.is_listening()));
}

#[test]
fn bridge_session_drop_stops_the_host() {
    let _startup_test_guard = lock_host_start_test();
    // Arrange
    let host = RunningHost::start(b"{}").expect("Host starts");

    // Act
    let endpoint = host.into_endpoint();

    // Assert
    assert!(!endpoint.is_listening());
}

#[test]
fn bridge_session_accepts_otlp_only_on_the_service_profile() {
    let _startup_test_guard = lock_host_start_test();
    let runtime_options = br#"{"hostConfig":{"observability":{"otlp":{
        "endpoint":"http://127.0.0.1:4318","signals":["traces"]
    }}}}"#;
    let options = br#"{"hostConfig":{"observability":{"otlp":{
        "endpoint":"http://127.0.0.1:4318","signals":["traces"]
    }}},"nativeProfile":"service"}"#;
    let runtime_host = RunningHost::start(runtime_options);

    assert!(
        runtime_host.is_err(),
        "runtime profile rejects managed OTLP configuration"
    );
    let host = RunningHost::start(options);

    #[cfg(feature = "service")]
    host.expect("service Host enables OTLP")
        .session
        .stop(10_000)
        .expect("shutdown OTLP resource with the Host");
    #[cfg(not(feature = "service"))]
    assert!(
        host.is_err(),
        "runtime must reject managed OTLP configuration"
    );
}

#[cfg(feature = "service")]
#[expect(
    clippy::expect_used,
    reason = "The service profile is built from the assembled HTTP package and its versioned capability descriptor fixture."
)]
fn native_http_connector_profile() -> Value {
    let package = http_provider::package();
    let package_pin = ConnectorPackagePin::from_package(&package);
    let catalog: Value = from_slice(include_bytes!(
        "../../../contracts/1.0.0/capability-descriptors.json"
    ))
    .expect("capability descriptor catalog");
    let descriptor = catalog["capabilities"]
        .as_array()
        .expect("capability descriptors")
        .iter()
        .find(|descriptor| descriptor["name"] == "flektor.http.request.v1")
        .cloned()
        .expect("HTTP request capability descriptor");
    let descriptor: CapabilityDescriptor =
        from_value(descriptor).expect("HTTP request capability descriptor shape");
    let binding = ConnectorProviderBinding::from_descriptor(
        CapabilityProviderIdentity {
            id: "flektor-provider-http".into(),
            version: package_pin.version.clone(),
        },
        &descriptor,
    );
    let mut profile = ConnectorProfile::default();
    profile.packages.push(package_pin);
    profile.bindings.push(binding);
    profile.permissions.insert("network.egress".into());
    profile.allow_egress = true;
    to_value(profile).expect("service connector profile")
}

#[cfg(feature = "service")]
#[test]
fn service_bridge_starts_with_native_http_provider() {
    let _startup_test_guard = lock_host_start_test();
    let options = to_vec(&json!({
        "nativeProfile": "service",
        "egressOrigins": ["http://127.0.0.1:12345"],
        "allowPrivateNetworks": true,
        "hostConfig": {"connectorProfile": native_http_connector_profile()}
    }))
    .expect("service HTTP provider options");
    let runtime_options = to_vec(&json!({
        "egressOrigins": ["http://127.0.0.1:12345"],
        "allowPrivateNetworks": true,
        "hostConfig": {"connectorProfile": native_http_connector_profile()}
    }))
    .expect("runtime HTTP provider options");
    assert!(
        RunningHost::start(&runtime_options).is_err(),
        "runtime profile rejects service connector packages"
    );
    let host = RunningHost::start(&options).expect("service Host starts with the HTTP provider");
    host.session.stop(10_000).expect("stop service Host");
}

#[cfg(feature = "service")]
#[test]
fn service_bridge_exports_a_trace_to_the_configured_collector() {
    let _startup_test_guard = lock_host_start_test();
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("collector runtime")
        .block_on(assert_service_bridge_exports_a_trace());
}

#[cfg(feature = "service")]
#[expect(
    clippy::expect_used,
    reason = "The trace-export test depends on local listener, service, and SDK fixtures being valid."
)]
async fn assert_service_bridge_exports_a_trace() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("collector");
    let endpoint = format!(
        "http://{}",
        listener.local_addr().expect("collector address")
    );
    let (send, mut reports) = mpsc::channel(16);
    let server = Router::new().route(
        "/v1/traces",
        post(move |body: Bytes| {
            let send = send.clone();
            async move {
                let _ = send.try_send(body);
                StatusCode::OK
            }
        }),
    );
    let collector = spawn(async move { serve(listener, server).await });
    let scope = Scope::new("sdk05", "bridge", "test");
    let options = json!({
        "nativeProfile": "service",
        "managedScope": scope,
        "hostConfig": {"observability": {
            "spans": {"enabled": true},
            "otlp": {"endpoint": endpoint, "serviceName": "sdk05-bridge", "signals": ["traces"]}
        }}
    });
    let host = RunningHost::start(options.to_string().as_bytes()).expect("service Host");
    let client = Flektor::connect(
        FlektorConnection::new(host.endpoint.0.clone(), scope)
            .expect("service connection")
            .with_token(host.token.clone()),
    )
    .await
    .expect("service client");
    let workflow = client
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "sdk05-otel-test", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}]
        }))
        .await
        .expect("register workflow");
    let result = client
        .run(&workflow, json!({}))
        .await
        .expect("run workflow");
    assert_eq!(result.status, ExecutionStatus::Succeeded);

    let trace = timeout(Duration::from_secs(5), reports.recv())
        .await
        .expect("collector receives traces before deadline")
        .expect("collector remains open");
    let trace: Value = from_slice(&trace).expect("OTLP trace payload");
    assert!(
        trace["resourceSpans"]
            .as_array()
            .is_some_and(|spans| !spans.is_empty())
    );
    assert!(trace.to_string().contains("sdk05-bridge"));
    client.close().await.expect("close managed client");
    host.session.stop(10_000).expect("stop Host");
    collector.abort();
}

#[test]
fn bridge_session_rejects_invalid_start_options() {
    // Arrange
    let malformed = b"not json";
    let unknown_field = br#"{"surprise":true}"#;
    let oversized = vec![b' '; 64 * 1024 + 1];

    // Act
    let malformed_error = BridgeSession::start(malformed)
        .err()
        .expect("malformed JSON is rejected");
    let unknown_error = BridgeSession::start(unknown_field)
        .err()
        .expect("unknown options are rejected");
    let oversized_error = BridgeSession::start(&oversized)
        .err()
        .expect("oversized options are rejected");

    // Assert
    assert_eq!(malformed_error.status, 1);
    assert_eq!(unknown_error.status, 1);
    assert_eq!(oversized_error.status, 1);
    assert!(!malformed_error.message.is_empty());
    assert!(!unknown_error.message.is_empty());
    assert!(!oversized_error.message.is_empty());
}

#[test]
fn bridge_info_reports_the_current_abi_identity() {
    // Arrange
    let expected_bridge = "flektor.core-bridge";

    // Act
    let result = BridgeInfo::read();

    // Assert
    let info = result.expect("bridge identity");
    assert_eq!(info["bridge"], expected_bridge);
    assert_eq!(info["abiVersion"], 2);
    assert_eq!(info["abiMinor"], FLEKTOR_LOOPBACK_HOST_ABI_MINOR);
    let expected_profile = if cfg!(all(feature = "service", feature = "test-session")) {
        "universal"
    } else if cfg!(feature = "conformance") {
        "conformance"
    } else if cfg!(feature = "test-session") {
        "testing"
    } else if cfg!(feature = "service") {
        "service"
    } else if cfg!(feature = "runtime") {
        "runtime"
    } else if cfg!(feature = "graph-code") {
        "graph-code"
    } else {
        "graph"
    };
    assert_eq!(info["profile"], expected_profile);
    if cfg!(feature = "service") {
        let allocator = if cfg!(all(feature = "alloc-jemalloc", target_os = "linux")) {
            "jemalloc"
        } else {
            "system"
        };
        assert_eq!(info["allocator"], allocator);
    } else {
        assert!(info.get("allocator").is_none());
    }
    let capabilities = info["capabilities"]
        .as_array()
        .expect("compiled capability list");
    assert!(
        capabilities
            .iter()
            .any(|item| item.as_str() == Some("graph"))
    );
    assert_eq!(
        capabilities
            .iter()
            .any(|item| item.as_str() == Some("code")),
        cfg!(feature = "graph-code")
    );
    assert_eq!(
        capabilities
            .iter()
            .any(|item| item.as_str() == Some("component-manager")),
        cfg!(feature = "components")
    );
    assert_eq!(
        capabilities
            .iter()
            .any(|item| item.as_str() == Some("conformance")),
        cfg!(feature = "conformance")
    );
}

#[test]
fn loopback_listener_binds_to_ipv4_localhost() {
    let _startup_test_guard = lock_host_start_test();
    // Arrange
    let host = RunningHost::start(b"{}").expect("Host starts");
    let endpoint = &host.endpoint;

    // Act
    let is_loopback = endpoint.is_loopback_ipv4();
    let is_listening = endpoint.is_listening();
    let stop_result = host.session.stop(10_000);

    // Assert
    assert!(is_loopback);
    assert!(is_listening);
    assert_eq!(stop_result, Ok(()));
}
