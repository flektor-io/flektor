//! REF-08 deadline fixtures for the PostgreSQL provider against a peer that never answers.
//!
//! These are deterministic local cases. They are not evidence about a live PostgreSQL service,
//! which `promotion.rs` covers.
#![cfg(feature = "sql-postgres")]
#![expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use flektor_connector_sql_provider::{KIND, PostgresSqlProvider, QUERY_CAPABILITY, SqlProvider};
use flektor_contracts::ports::{
    EgressError, EgressPolicy, EgressResolver, OriginRule, PolicyEgressAuthorizer,
};
use flektor_plugin_sdk::{
    CancellationContext, CapabilityInvocationContext, CapabilityInvocationRequest,
    CapabilityInvoker, CapabilityRequirement, ConnectorErrorKind, ConnectorServices,
    DataErrorClass, Invocation, OperatorError, SecretHandleResolver,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, copy, sink};
use tokio::net::{TcpListener, TcpStream};
use tokio::spawn;
use tokio::time::timeout;

struct Loopback;

#[async_trait]
impl EgressResolver for Loopback {
    async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
    }
}

struct FixedDsn(String);

impl SecretHandleResolver for FixedDsn {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Ok(self.0.clone().into_bytes())
    }
}

/// Stands in for the Host, which attaches the invocation context to a capability call.
struct HostContext(PostgresSqlProvider);

#[async_trait]
impl CapabilityInvoker for HostContext {
    async fn invoke(&self, _capability: &str, input: Value) -> Result<Value, OperatorError> {
        let mut request = Fixture::query_request(None);
        request.input = input;
        self.0.invoke_with_context(request).await
    }

    async fn invoke_required(
        &self,
        requirement: &CapabilityRequirement,
        input: Value,
    ) -> Result<Value, OperatorError> {
        self.invoke(&requirement.name, input).await
    }
}

struct Fixture;

impl Fixture {
    async fn stalled_database(statement_timeout_ms: u64) -> (TcpListener, PostgresSqlProvider) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("address").port();
        let mut policy = EgressPolicy {
            allow_private_networks: true,
            ..EgressPolicy::default()
        };
        policy
            .allowed_origins
            .insert(OriginRule::new("postgres", "127.0.0.1", Some(port)));
        let provider = PostgresSqlProvider::configured(
            json!({"connectionProfiles": {"orders": {
                "dsn": "@secret.ORDERS_DATABASE_URL",
                "acquireTimeoutMs": 60_000,
                "statementTimeoutMs": statement_timeout_ms,
            }}}),
            Arc::new(FixedDsn(format!(
                "postgres://user:password@127.0.0.1:{port}/orders?sslmode=verify-full"
            ))),
            Arc::new(PolicyEgressAuthorizer::new(policy, Loopback)),
            None,
        )
        .expect("provider");
        (listener, provider)
    }

    fn query_config() -> Value {
        json!({
            "connectionProfile": "orders",
            "driverProfile": "postgres",
            "operation": "query",
            "statement": "SELECT 1",
        })
    }

    fn query_request(deadline_unix_ms: Option<u64>) -> CapabilityInvocationRequest {
        CapabilityInvocationRequest {
            capability: QUERY_CAPABILITY.into(),
            operation: "query".into(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input: Fixture::query_config(),
            context: CapabilityInvocationContext {
                deadline_unix_ms,
                ..CapabilityInvocationContext::default()
            },
        }
    }

    fn unix_now_ms() -> u64 {
        u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock after the Unix epoch")
                .as_millis(),
        )
        .expect("current time in milliseconds")
    }

    async fn assert_not_contacted(listener: &TcpListener) {
        assert!(
            timeout(Duration::from_millis(200), listener.accept())
                .await
                .is_err(),
            "the driver must not be contacted"
        );
    }

    /// Accepts the driver connection and reads its first bytes, so that I/O is in progress.
    async fn accept_startup(listener: &TcpListener) -> TcpStream {
        let (mut stream, _) = timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("driver connects")
            .expect("accept");
        let mut startup = [0_u8; 8];
        stream.read_exact(&mut startup).await.expect("startup");
        stream
    }

    async fn assert_closed(mut stream: TcpStream) {
        timeout(Duration::from_secs(5), copy(&mut stream, &mut sink()))
            .await
            .expect("driver connection closes")
            .expect("orderly close");
    }

    fn operator_invocation(
        provider: PostgresSqlProvider,
        services: ConnectorServices,
    ) -> Invocation {
        Invocation {
            input: Fixture::query_config(),
            invocation_id: "ref-08".into(),
            idempotency_key: "ref-08".into(),
            services: ConnectorServices {
                capabilities: Arc::new(HostContext(provider)),
                ..services
            },
            ..Invocation::default()
        }
    }
}

#[tokio::test]
async fn expired_deadline_fails_without_contacting_the_driver() {
    // Arrange
    let (listener, provider) = Fixture::stalled_database(60_000).await;

    // Act
    let error = provider
        .invoke_with_context(Fixture::query_request(Some(1)))
        .await
        .expect_err("expired deadline");

    // Assert
    assert_eq!(error, DataErrorClass::Timeout.into_operator_error());
    Fixture::assert_not_contacted(&listener).await;
}

#[tokio::test]
async fn zero_operation_timeout_is_rejected_without_contacting_the_driver() {
    // Arrange
    let (listener, provider) = Fixture::stalled_database(60_000).await;
    let mut request = Fixture::query_request(None);
    request.input["statementTimeoutMs"] = json!(0);

    // Act
    let error = provider
        .invoke_with_context(request)
        .await
        .expect_err("zero timeout");

    // Assert
    assert_eq!(error.kind, ConnectorErrorKind::Validation);
    Fixture::assert_not_contacted(&listener).await;
}

#[tokio::test]
async fn remaining_budget_ends_stalled_driver_io_with_the_data_timeout_class() {
    // Arrange
    let (listener, provider) = Fixture::stalled_database(60_000).await;
    let started = Instant::now();
    let request = Fixture::query_request(Some(Fixture::unix_now_ms() + 500));
    let invocation = spawn(async move { provider.invoke_with_context(request).await });

    // Act
    let stream = Fixture::accept_startup(&listener).await;
    let error = timeout(Duration::from_secs(10), invocation)
        .await
        .expect("bounded by the invocation deadline")
        .expect("invocation task")
        .expect_err("stalled driver");

    // Assert
    assert_eq!(error, DataErrorClass::Timeout.into_operator_error());
    assert!(started.elapsed() >= Duration::from_millis(400));
    drop(stream);
}

#[tokio::test]
async fn cancellation_during_driver_io_drops_the_connection() {
    // Arrange
    let (listener, provider) = Fixture::stalled_database(60_000).await;
    let cancellation = Arc::new(CancellationContext::default());
    let invocation = Fixture::operator_invocation(
        provider,
        ConnectorServices {
            cancellation: cancellation.clone(),
            ..ConnectorServices::default()
        },
    );
    let handler = SqlProvider::registration(KIND, QUERY_CAPABILITY).handler;
    let task = spawn(async move { handler.invoke(invocation).await });
    let stream = Fixture::accept_startup(&listener).await;

    // Act
    cancellation.cancel();
    let error = timeout(Duration::from_secs(5), task)
        .await
        .expect("cancellation is observed during I/O")
        .expect("handler task")
        .expect_err("cancelled");

    // Assert
    assert_eq!(error, DataErrorClass::Cancelled.into_operator_error());
    Fixture::assert_closed(stream).await;
    Fixture::assert_not_contacted(&listener).await;
}

#[tokio::test]
async fn operator_deadline_during_driver_io_has_the_data_timeout_class() {
    // Arrange
    let (listener, provider) = Fixture::stalled_database(60_000).await;
    let invocation = Fixture::operator_invocation(
        provider,
        ConnectorServices {
            deadline: Some(Instant::now() + Duration::from_millis(500)),
            ..ConnectorServices::default()
        },
    );
    let handler = SqlProvider::registration(KIND, QUERY_CAPABILITY).handler;
    let task = spawn(async move { handler.invoke(invocation).await });
    let stream = Fixture::accept_startup(&listener).await;

    // Act
    let error = timeout(Duration::from_secs(10), task)
        .await
        .expect("bounded by the operator deadline")
        .expect("handler task")
        .expect_err("stalled driver");

    // Assert
    assert_eq!(error, DataErrorClass::Timeout.into_operator_error());
    Fixture::assert_closed(stream).await;
}
