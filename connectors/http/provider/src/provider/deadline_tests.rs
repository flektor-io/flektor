//! REF-08 deadline fixtures for the HTTP provider. The scenario IDs D1 to D8 are shared with the
//! SQL provider and described in `docs/RFC/RFC-REF-08-provider-reuse.md`.
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flektor_plugin_sdk::{
    CancellationContext, CapabilityInvocationContext, CapabilityInvocationRequest,
    CapabilityInvoker, ConnectorErrorKind, ConnectorServices, HTTP_REQUEST_CAPABILITY, Invocation,
    OperatorError,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy, sink};
use tokio::net::{TcpListener, TcpStream};
use tokio::spawn;
use tokio::time::timeout;

use crate::provider_http::provider::transport::{bounded_timeout, remaining_deadline};
use crate::provider_http::provider::{HttpProvider, registration};

fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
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

async fn stalled_server() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}/", listener.local_addr().expect("address"));
    (listener, url)
}

async fn assert_not_contacted(listener: &TcpListener) {
    assert!(
        timeout(ms(200), listener.accept()).await.is_err(),
        "the server must not be contacted"
    );
}

/// Accepts the client connection and reads its first bytes, so that I/O is in progress.
async fn accept_request(listener: &TcpListener) -> TcpStream {
    let (mut stream, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("client connects")
        .expect("accept");
    let mut start = [0_u8; 4];
    stream.read_exact(&mut start).await.expect("request");
    stream
}

async fn assert_closed(mut stream: TcpStream) {
    timeout(Duration::from_secs(5), copy(&mut stream, &mut sink()))
        .await
        .expect("client connection closes")
        .expect("orderly close");
}

fn request(input: Value, deadline_unix_ms: Option<u64>) -> CapabilityInvocationRequest {
    CapabilityInvocationRequest {
        capability: HTTP_REQUEST_CAPABILITY.into(),
        operation: "request".into(),
        descriptor_digest: String::new(),
        request_schema_digest: String::new(),
        response_schema_digest: String::new(),
        input,
        context: CapabilityInvocationContext {
            deadline_unix_ms,
            ..CapabilityInvocationContext::default()
        },
    }
}

fn provider() -> HttpProvider {
    HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider")
}

fn operator_invocation(url: &str, timeout_ms: u64, services: ConnectorServices) -> Invocation {
    Invocation {
        input: json!({"url": url, "method": "GET", "timeoutMs": timeout_ms}),
        services: ConnectorServices {
            capabilities: Arc::new(provider()),
            ..services
        },
        ..Invocation::default()
    }
}

#[test]
fn shorter_duration_wins_for_the_shared_scenarios() {
    // The second argument is the remaining budget. SQL applies its binding ceiling first.
    for (scenario, configured, deadline, expected) in [
        ("D1 below the ceiling", 30, Some(100), 30),
        ("D2 above the ceiling", 500, Some(100), 100),
        ("D3 remaining budget below 30", 30, Some(10), 10),
        ("D3 remaining budget below 500", 500, Some(10), 10),
        ("D4 no deadline", 100, None, 100),
        ("D5 equal bounds", 100, Some(100), 100),
    ] {
        assert_eq!(
            bounded_timeout(ms(configured), deadline.map(ms)).expect(scenario),
            ms(expected),
            "{scenario}"
        );
    }
    // D8: the standard minimum does not overflow.
    assert_eq!(
        bounded_timeout(Duration::MAX, Some(ms(10))).expect("oversized configured"),
        ms(10)
    );
    assert_eq!(
        bounded_timeout(ms(10), Some(Duration::MAX)).expect("oversized deadline"),
        ms(10)
    );
}

#[test]
fn zero_and_expired_bounds_are_operator_deadline_errors() {
    // D6 and D7.
    for (configured, deadline) in [(ms(0), None), (ms(0), Some(ms(10))), (ms(10), Some(ms(0)))] {
        assert_eq!(
            bounded_timeout(configured, deadline).expect_err("zero bound"),
            OperatorError::deadline_exceeded()
        );
    }
    for deadline_unix_ms in [0, 1, unix_now_ms()] {
        assert_eq!(
            remaining_deadline(deadline_unix_ms).expect_err("expired deadline"),
            OperatorError::deadline_exceeded()
        );
    }
}

#[test]
fn unix_deadline_resolves_to_the_remaining_wall_time() {
    let before = unix_now_ms();
    let remaining = remaining_deadline(before + 60_000).expect("future deadline");
    let after = unix_now_ms();

    assert!(remaining <= ms(60_000));
    // One millisecond covers the truncation of `after`.
    assert!(remaining + ms(after - before + 1) >= ms(60_000));
    // D8: the largest wire value stays representable as a duration.
    assert!(remaining_deadline(u64::MAX).expect("oversized deadline") > ms(u64::MAX / 2));
}

#[tokio::test]
async fn invalid_bounds_fail_without_contacting_the_server() {
    // Arrange
    let (listener, url) = stalled_server().await;
    let provider = provider();

    // Act
    let expired = provider
        .invoke_with_context(request(json!({"url": url, "method": "GET"}), Some(1)))
        .await
        .expect_err("D6 expired deadline");
    let oversized = provider
        .invoke_with_context(request(
            json!({"url": url, "method": "GET", "timeoutMs": 120_001}),
            None,
        ))
        .await
        .expect_err("D8 oversized timeout");

    // Assert
    assert_eq!(expired, OperatorError::deadline_exceeded());
    assert_eq!(oversized.kind, ConnectorErrorKind::Validation);
    assert_not_contacted(&listener).await;
}

#[tokio::test]
async fn zero_request_timeout_selects_the_default_instead_of_expiring() {
    // Arrange: D7, `timeoutMs: 0` means the 30 s default at the request boundary.
    let (listener, url) = stalled_server().await;
    let request = request(json!({"url": url, "method": "GET", "timeoutMs": 0}), None);
    let invocation = spawn(async move { provider().invoke_with_context(request).await });

    // Act
    let stream = accept_request(&listener).await;

    // Assert
    assert!(!invocation.is_finished());
    invocation.abort();
    assert_closed(stream).await;
}

#[tokio::test]
async fn remaining_budget_ends_stalled_io_with_the_transport_timeout_class() {
    // Arrange
    let (listener, url) = stalled_server().await;
    let started = Instant::now();
    let request = request(
        json!({"url": url, "method": "GET", "timeoutMs": 60_000}),
        Some(unix_now_ms() + 500),
    );
    let invocation = spawn(async move { provider().invoke_with_context(request).await });

    // Act
    let stream = accept_request(&listener).await;
    let error = timeout(Duration::from_secs(10), invocation)
        .await
        .expect("bounded by the invocation deadline")
        .expect("invocation task")
        .expect_err("stalled server");

    // Assert
    assert_eq!(error.code, "FLEKTOR.HTTP.TRANSPORT");
    assert_eq!(error.kind, ConnectorErrorKind::Timeout);
    assert!(started.elapsed() >= ms(400));
    assert_closed(stream).await;
}

#[tokio::test]
async fn cancellation_during_io_is_reported_only_after_the_response() {
    // Arrange
    let (listener, url) = stalled_server().await;
    let cancellation = Arc::new(CancellationContext::default());
    let invocation = operator_invocation(
        &url,
        60_000,
        ConnectorServices {
            cancellation: cancellation.clone(),
            ..ConnectorServices::default()
        },
    );
    let mut task = spawn(async move { registration().handler.invoke(invocation).await });
    let mut stream = accept_request(&listener).await;

    // Act
    cancellation.cancel();
    let pending_after_cancel = timeout(ms(100), &mut task).await.is_err();
    stream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
        .await
        .expect("respond");
    let error = timeout(Duration::from_secs(5), task)
        .await
        .expect("handler completes")
        .expect("handler task")
        .expect_err("cancelled");

    // Assert: the handler does not observe the token while the request is in flight.
    assert!(pending_after_cancel);
    assert_eq!(error, OperatorError::cancelled());
    assert_not_contacted(&listener).await;
}

#[tokio::test]
async fn cancellation_during_stalled_io_waits_for_the_request_timeout() {
    // Arrange
    let (listener, url) = stalled_server().await;
    let cancellation = Arc::new(CancellationContext::default());
    let invocation = operator_invocation(
        &url,
        500,
        ConnectorServices {
            cancellation: cancellation.clone(),
            ..ConnectorServices::default()
        },
    );
    let task = spawn(async move { registration().handler.invoke(invocation).await });
    let stream = accept_request(&listener).await;

    // Act
    cancellation.cancel();
    let error = timeout(Duration::from_secs(10), task)
        .await
        .expect("bounded by the request timeout")
        .expect("handler task")
        .expect_err("stalled server");

    // Assert: the transport timeout is not replaced by a cancellation.
    assert_eq!(error.code, "FLEKTOR.HTTP.TRANSPORT");
    assert_eq!(error.kind, ConnectorErrorKind::Timeout);
    assert_closed(stream).await;
}
