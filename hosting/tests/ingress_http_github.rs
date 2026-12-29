// Invalid in-memory fixtures should fail immediately with their local setup context.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::{BTreeMap, BTreeSet};
use std::iter::empty;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderName, HeaderValue, Method, Request, StatusCode};
use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{NodeContext, Principal, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::workflow::{SourceBinding, SourceBindingRef, SourceBindingTarget};
use flektor_contracts::ports::{
    IngestReceipt, IngressEnvelope, IngressError, RuntimeEventSource, SourceBindingRegistryPort,
};
use flektor_host::ingress_http::{
    AdapterConfigError, BearerProfile, GitHubEvent, GitHubIdentity, GitHubInstallation,
    GitHubProfile, HttpIngressAdapter, HttpIngressConfig, HttpIngressProfileRoute,
    HttpIngressRoute, IngressLimits, IngressProfile, SecretWindow, attach_test_ingress_peer,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::Value;
use sha2::Sha256;
use tokio::sync::Mutex;
use tower::ServiceExt;

const PATH: &str = "/github";
const DELIVERY_ID: &str = "123e4567-e89b-12d3-a456-426614174000";
const CURRENT_SECRET: &[u8] = b"flektor-test-github-current-secret-32-bytes";
const NEXT_SECRET: &[u8] = b"flektor-test-github-next-secret-32-bytes!!";
const GITHUB_FIXTURE: &str = include_str!("fixtures/ingress-http/github-contract-v1.json");

struct TestSecretResolver;

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "current" => Ok(CURRENT_SECRET.to_vec()),
            "next" => Ok(NEXT_SECRET.to_vec()),
            _ => Err(OperatorError::new("secret_missing", "secret unavailable")),
        }
    }
}

#[derive(Default)]
struct TestSource {
    calls: AtomicUsize,
    receipts: Mutex<BTreeMap<String, Value>>,
    events: Mutex<Vec<IngressEnvelope>>,
}

#[async_trait]
impl RuntimeEventSource for TestSource {
    async fn ingest(
        &self,
        _context: &NodeContext,
        _binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let delivery_id = envelope.effective_delivery_id()?;
        let digest = serde_json::to_value(&envelope.event).map_err(|_| IngressError::Invalid)?;
        let mut receipts = self.receipts.lock().await;
        if let Some(previous) = receipts.get(&delivery_id) {
            if previous != &digest {
                return Err(IngressError::DigestConflict);
            }
            return Ok(IngestReceipt {
                delivery_id,
                duplicate: true,
                delivered_waits: 0,
            });
        }
        receipts.insert(delivery_id.clone(), digest);
        self.events.lock().await.push(envelope);
        Ok(IngestReceipt {
            delivery_id,
            duplicate: false,
            delivered_waits: 0,
        })
    }
}

struct TestBindings {
    calls: AtomicUsize,
    active: bool,
}

impl TestBindings {
    fn binding() -> SourceBinding {
        SourceBinding {
            scope: ProductScope::new("org", "project", "test").expect("scope"),
            binding_id: "github-events".into(),
            source_kind: "http".into(),
            topic: "github".into(),
            revision: 1,
            target: SourceBindingTarget::WorkflowTrigger {
                trigger_id: "github-event".into(),
            },
            enabled: true,
        }
    }
}

#[async_trait]
impl SourceBindingRegistryPort for TestBindings {
    async fn register(
        &self,
        _context: &NodeContext,
        binding: SourceBinding,
    ) -> Result<SourceBinding, CoreError> {
        Ok(binding)
    }

    async fn lookup(
        &self,
        _context: &NodeContext,
        _binding: &SourceBindingRef,
    ) -> Result<Option<SourceBinding>, CoreError> {
        Ok(None)
    }

    async fn active_bindings(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<SourceBinding>, CoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(if self.active {
            vec![Self::binding()]
        } else {
            Vec::new()
        })
    }
}

struct TestAdapter {
    adapter: HttpIngressAdapter,
    source: Arc<TestSource>,
    bindings: Arc<TestBindings>,
}

fn test_adapter(max_body_bytes: usize, installation: Option<GitHubInstallation>) -> TestAdapter {
    test_adapter_with_events(max_body_bytes, installation, default_events()).expect("adapter")
}

fn default_events() -> BTreeMap<String, GitHubEvent> {
    BTreeMap::from([
        ("issues".into(), GitHubEvent::required(["/action"])),
        (
            "ping".into(),
            GitHubEvent::required(["/zen"]).identity(GitHubIdentity::DeliveryGuid),
        ),
        ("push".into(), GitHubEvent::required(["/action"])),
    ])
}

fn test_adapter_with_events(
    max_body_bytes: usize,
    installation: Option<GitHubInstallation>,
    events: BTreeMap<String, GitHubEvent>,
) -> Result<TestAdapter, AdapterConfigError> {
    let source = Arc::new(TestSource::default());
    let bindings = Arc::new(TestBindings {
        calls: AtomicUsize::new(0),
        active: true,
    });
    let now = Utc::now();
    let route = HttpIngressRoute {
        path: PATH.into(),
        scope: ProductScope::new("org", "project", "test").expect("scope"),
        binding_id: "github-events".into(),
        principal: Principal::anonymous(),
        limits: IngressLimits {
            max_body_bytes,
            request_deadline: Duration::from_secs(10),
            requests_per_second: 100,
            max_concurrency: 32,
        },
        allowed_remote_ips: Vec::new(),
        bearer: None,
    };
    let profile = GitHubProfile {
        secrets: BearerProfile {
            current: SecretWindow {
                secret_handle: "current".into(),
                not_before: now - ChronoDuration::minutes(1),
                not_after: now + ChronoDuration::hours(1),
            },
            next: None,
        },
        source: "urn:flektor:github:repo-owner/repo-name".into(),
        installation,
        events,
    };
    let adapter = HttpIngressAdapter::new_with_profiles(
        HttpIngressConfig::loopback(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            vec![route],
        ),
        vec![HttpIngressProfileRoute {
            path: PATH.into(),
            profile: IngressProfile::GitHub(profile),
        }],
        source.clone(),
        bindings.clone(),
        &TestSecretResolver,
    )?;
    Ok(TestAdapter {
        adapter,
        source,
        bindings,
    })
}

fn signature(secret: &[u8], body: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC key");
    mac.update(body);
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

fn captured_delivery(event: &str, body: &[u8]) -> (String, String, String) {
    (
        signature(CURRENT_SECRET, body),
        DELIVERY_ID.to_owned(),
        event.to_owned(),
    )
}

fn request(
    body: &[u8],
    signature: Option<&str>,
    delivery: Option<&str>,
    event: Option<&str>,
) -> Request<Body> {
    request_with_content_type(body, signature, delivery, event, Some("application/json"))
}

fn request_with_content_type(
    body: &[u8],
    signature: Option<&str>,
    delivery: Option<&str>,
    event: Option<&str>,
    content_type: Option<&str>,
) -> Request<Body> {
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(PATH)
        .body(Body::from(body.to_vec()))
        .expect("request");
    request.headers_mut().insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&body.len().to_string()).expect("content length"),
    );
    if let Some(content_type) = content_type {
        request.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_str(content_type).expect("content type"),
        );
    }
    for (name, value) in [
        ("x-hub-signature-256", signature),
        ("x-github-delivery", delivery),
        ("x-github-event", event),
    ] {
        if let Some(value) = value {
            request.headers_mut().insert(
                HeaderName::from_static(name),
                HeaderValue::from_str(value).expect("header value"),
            );
        }
    }
    attach_test_ingress_peer(
        &mut request,
        "127.0.0.1:43123"
            .parse::<SocketAddr>()
            .expect("peer address"),
    );
    request
}

async fn send(adapter: &HttpIngressAdapter, request: Request<Body>) -> (StatusCode, Value) {
    let response = adapter.router().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4096).await.expect("body");
    let body = serde_json::from_slice(&bytes).expect("JSON response");
    (status, body)
}

fn assert_response_matches_fixture(fixture: &Value, case: &str, response: &(StatusCode, Value)) {
    let expected = &fixture["responses"][case];
    assert_eq!(response.0.as_u16(), expected["status"]);
    if expected["code"].is_null() {
        assert!(response.1["deliveryId"].is_string());
    } else {
        assert_eq!(response.1["code"], expected["code"]);
        assert_eq!(response.1["retryable"], expected["retryable"]);
    }
}

fn payload() -> &'static [u8] {
    br#"{ "repository": { "full_name": "repo-owner/repo-name" }, "action": "created" }"#
}

fn signed_request(body: &[u8]) -> Request<Body> {
    let (signature, delivery_id, event) = captured_delivery("push", body);
    request(body, Some(&signature), Some(&delivery_id), Some(&event))
}

fn request_with(delivery_id: &str, event: &str, body: &[u8]) -> Request<Body> {
    request(
        body,
        Some(&signature(CURRENT_SECRET, body)),
        Some(delivery_id),
        Some(event),
    )
}

#[tokio::test]
async fn valid_signature_over_the_original_bytes_is_accepted() {
    // Arrange
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    let test = test_adapter(1024, None);
    let body = payload();

    // Act
    let (status, response) = send(&test.adapter, signed_request(body)).await;
    let events = test.source.events.lock().await;

    // Assert
    assert_eq!(fixture["contractVersion"], 1);
    assert_eq!(
        fixture["sourceEventIdentity"]["default"],
        "lowercase-sha256-hex-of-verified-body"
    );
    assert!(fixture["requestHeaders"].as_array().is_some_and(|headers| {
        [
            "Content-Type",
            "X-Hub-Signature-256",
            "X-GitHub-Delivery",
            "X-GitHub-Event",
        ]
        .into_iter()
        .all(|header| headers.contains(&Value::String(header.into())))
    }));
    assert_eq!(status.as_u16(), fixture["responses"]["accepted"]["status"]);
    assert_eq!(response["contractVersion"], 1);
    assert_eq!(response["deliveryId"].as_str().unwrap().len(), 71);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event.event_type, "push");
    assert_eq!(
        events[0].event.payload["repository"]["full_name"],
        "repo-owner/repo-name"
    );
}

#[tokio::test]
async fn invalid_missing_sha1_and_wrong_prefix_signatures_return_the_same_401() {
    // Arrange
    let test = test_adapter(1024, None);
    let body = b"not-json";
    let invalid = [
        None,
        Some("sha1=0000000000000000000000000000000000000000"),
        Some("SHA256=0000000000000000000000000000000000000000000000000000000000000000"),
        Some("sha256=0000000000000000000000000000000000000000000000000000000000000000"),
    ];

    // Act
    let mut responses = Vec::with_capacity(invalid.len());
    for signature in invalid {
        responses.push(
            send(
                &test.adapter,
                request(body, signature, Some(DELIVERY_ID), Some("push")),
            )
            .await,
        );
    }

    // Assert
    let expected = responses.first().expect("at least one case");
    assert_eq!(expected.0, StatusCode::UNAUTHORIZED);
    assert!(responses.iter().all(|response| response == expected));
    assert_eq!(test.bindings.calls.load(Ordering::SeqCst), 0);
    assert_eq!(test.source.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn missing_delivery_missing_event_or_denied_event_is_rejected_before_parsing() {
    // Arrange
    let test = test_adapter(1024, None);
    let body = b"not-json";
    let valid_signature = signature(CURRENT_SECRET, body);
    let missing_delivery = request(body, Some(&valid_signature), None, Some("push"));
    let invalid_delivery = request(
        body,
        Some(&valid_signature),
        Some("not-a-guid"),
        Some("push"),
    );
    let missing_event = request(body, Some(&valid_signature), Some(DELIVERY_ID), None);
    let denied_event = request(
        body,
        Some(&valid_signature),
        Some(DELIVERY_ID),
        Some("deployment_status"),
    );

    // Act
    let missing = send(&test.adapter, missing_delivery).await;
    let invalid = send(&test.adapter, invalid_delivery).await;
    let missing_event = send(&test.adapter, missing_event).await;
    let denied = send(&test.adapter, denied_event).await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "invalid_delivery", &missing);
    assert_response_matches_fixture(&fixture, "invalid_delivery", &invalid);
    assert_response_matches_fixture(&fixture, "missing_event", &missing_event);
    assert_response_matches_fixture(&fixture, "event_rejected", &denied);
    assert_eq!(test.bindings.calls.load(Ordering::SeqCst), 0);
    assert_eq!(test.source.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn invalid_json_is_rejected_before_binding_lookup() {
    // Arrange
    let test = test_adapter(1024, None);
    let body = b"not-json";
    let request = signed_request(body);

    // Act
    let response = send(&test.adapter, request).await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "invalid_payload", &response);
    assert_eq!(test.bindings.calls.load(Ordering::SeqCst), 0);
    assert_eq!(test.source.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn different_signed_bodies_create_distinct_payload_identities_even_with_the_same_guid() {
    // Arrange
    let test = test_adapter(1024, None);
    let original = br#"{"action":"opened"}"#;
    let changed = br#"{"action":"closed"}"#;

    // Act
    let first = send(&test.adapter, signed_request(original)).await;
    let second = send(&test.adapter, signed_request(changed)).await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "accepted", &first);
    assert_response_matches_fixture(&fixture, "accepted", &second);
    assert_eq!(test.source.events.lock().await.len(), 2);
}

#[tokio::test]
async fn legitimate_redelivery_with_the_same_guid_and_body_is_still_a_duplicate() {
    // Arrange
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    let test = test_adapter(1024, None);
    let body = payload();

    // Act
    let first = send(&test.adapter, signed_request(body)).await;
    let second = send(&test.adapter, request_with(DELIVERY_ID, "push", body)).await;

    // Assert
    assert_eq!(first.0.as_u16(), fixture["responses"]["accepted"]["status"]);
    assert_eq!(
        second.0.as_u16(),
        fixture["responses"]["duplicate"]["status"]
    );
    assert_eq!(first.1, second.1);
    assert_eq!(test.source.calls.load(Ordering::SeqCst), 2);
    assert_eq!(test.source.events.lock().await.len(), 1);
}

#[tokio::test]
async fn same_body_with_another_event_header_is_a_conflict() {
    // Arrange
    let test = test_adapter(1024, None);
    let body = payload();

    // Act
    let push = send(&test.adapter, request_with(DELIVERY_ID, "push", body)).await;
    let issues = send(&test.adapter, request_with(DELIVERY_ID, "issues", body)).await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "accepted", &push);
    assert_response_matches_fixture(&fixture, "payload_conflict", &issues);
    assert_eq!(test.source.events.lock().await.len(), 1);
}

#[tokio::test]
async fn event_shape_mismatch_returns_the_new_code_before_binding_lookup_and_activates_nothing() {
    // Arrange
    let events = BTreeMap::from([(
        "push".into(),
        GitHubEvent::required(["/ref", "/repository"]),
    )]);
    let test = test_adapter_with_events(1024, None, events).expect("valid event profile");
    let body = br#"{"repository":{"full_name":"repo-owner/repo-name"}}"#;

    // Act
    let response = send(&test.adapter, request_with(DELIVERY_ID, "push", body)).await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "event_payload_mismatch", &response);
    assert_eq!(test.bindings.calls.load(Ordering::SeqCst), 0);
    assert_eq!(test.source.calls.load(Ordering::SeqCst), 0);
    assert!(test.source.events.lock().await.is_empty());
}

#[tokio::test]
async fn event_shape_match_is_accepted_and_forwards_the_unmodified_payload() {
    // Arrange
    let events = BTreeMap::from([(
        "push".into(),
        GitHubEvent::required(["/ref", "/repository"]),
    )]);
    let test = test_adapter_with_events(1024, None, events).expect("valid event profile");
    let body = br#"{"ref":"refs/heads/main","repository":{"full_name":"repo-owner/repo-name"},"optional":null}"#;

    // Act
    let response = send(&test.adapter, request_with(DELIVERY_ID, "push", body)).await;
    let events = test.source.events.lock().await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "accepted", &response);
    let expected_payload: serde_json::Map<String, Value> =
        serde_json::from_slice(body).expect("GitHub payload JSON object");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event.payload, expected_payload);
}

#[test]
fn invalid_profile_construction_is_rejected() {
    // Arrange
    let no_events = BTreeMap::new();
    let no_pointers = BTreeMap::from([("push".into(), GitHubEvent::required(empty::<String>()))]);
    let oversized_pointer = format!("/{}", "x".repeat(256));
    let long_pointer =
        BTreeMap::from([("push".into(), GitHubEvent::required([oversized_pointer]))]);

    // Act
    let empty_events = test_adapter_with_events(1024, None, no_events);
    let empty_shape = test_adapter_with_events(1024, None, no_pointers);
    let long_shape = test_adapter_with_events(1024, None, long_pointer);

    // Assert
    assert_eq!(empty_events.err(), Some(AdapterConfigError::Invalid));
    assert_eq!(empty_shape.err(), Some(AdapterConfigError::Invalid));
    assert_eq!(long_shape.err(), Some(AdapterConfigError::Invalid));
}

#[tokio::test]
async fn an_event_declared_with_delivery_guid_identity_accepts_identical_bodies_under_new_guids() {
    // Arrange
    let test = test_adapter(1024, None);
    let body = br#"{"zen":"Keep it logically awesome."}"#;

    // Act
    let first = send(&test.adapter, request_with(DELIVERY_ID, "ping", body)).await;
    let second = send(
        &test.adapter,
        request_with("123e4567-e89b-12d3-a456-426614174001", "ping", body),
    )
    .await;
    let events = test.source.events.lock().await;

    // Assert
    assert_eq!(first.0, StatusCode::ACCEPTED);
    assert_eq!(second.0, StatusCode::ACCEPTED);
    assert_eq!(events.len(), 2);
}

#[tokio::test]
async fn replay_with_a_new_delivery_id_is_a_duplicate() {
    // Arrange
    let test = test_adapter(1024, None);
    let body = payload();

    // Act
    let first = send(&test.adapter, request_with(DELIVERY_ID, "push", body)).await;
    let second = send(
        &test.adapter,
        request_with("123e4567-e89b-12d3-a456-426614174001", "push", body),
    )
    .await;

    // Assert
    assert_eq!(first.0, StatusCode::ACCEPTED);
    assert_eq!(second.0, StatusCode::OK);
    assert_eq!(first.1, second.1);
    assert_eq!(test.source.events.lock().await.len(), 1);
}

#[tokio::test]
async fn oversized_body_returns_413_before_hashing() {
    // Arrange
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    let test = test_adapter(8, None);
    let body = b"123456789";

    // Act
    let response = send(&test.adapter, signed_request(body)).await;

    // Assert
    assert_response_matches_fixture(&fixture, "payload_too_large", &response);
    assert_eq!(test.bindings.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_single_altered_byte_fails_verification() {
    // Arrange
    let test = test_adapter(1024, None);
    let original = payload();
    let altered = original
        .iter()
        .enumerate()
        .map(|(index, byte)| if index == 2 { b'[' } else { *byte })
        .collect::<Vec<_>>();

    // Act
    let response = send(
        &test.adapter,
        request(
            &altered,
            Some(&signature(CURRENT_SECRET, original)),
            Some(DELIVERY_ID),
            Some("push"),
        ),
    )
    .await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "signature_rejected", &response);
    assert_eq!(test.bindings.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn verified_payload_is_forwarded_as_opaque_json() {
    // Arrange
    let installation = GitHubInstallation {
        json_pointer: "/installation/id".into(),
        allowed_ids: BTreeSet::from(["42".into()]),
    };
    let test = test_adapter(1024, Some(installation));
    let body = br#"{"installation":{"id":42},"repository":{"private":true,"topics":["durable","webhook"]},"action":"created","optional":null}"#;

    // Act
    let response = send(&test.adapter, signed_request(body)).await;
    let events = test.source.events.lock().await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "accepted", &response);
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].source_id,
        "urn:flektor:github:repo-owner/repo-name:42"
    );
    let expected_payload: serde_json::Map<String, Value> =
        serde_json::from_slice(body).expect("GitHub payload JSON object");
    assert_eq!(events[0].event.payload, expected_payload);
}

#[tokio::test]
async fn non_json_or_missing_content_type_is_rejected_before_binding_lookup() {
    // Arrange
    let test = test_adapter(1024, None);
    let body = payload();
    let signature = signature(CURRENT_SECRET, body);
    let non_json = request_with_content_type(
        body,
        Some(&signature),
        Some(DELIVERY_ID),
        Some("push"),
        Some("text/plain"),
    );
    let missing = request_with_content_type(
        body,
        Some(&signature),
        Some(DELIVERY_ID),
        Some("push"),
        None,
    );

    // Act
    let non_json = send(&test.adapter, non_json).await;
    let missing = send(&test.adapter, missing).await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "unsupported_media_type", &non_json);
    assert_response_matches_fixture(&fixture, "unsupported_media_type", &missing);
    assert_eq!(test.bindings.calls.load(Ordering::SeqCst), 0);
    assert_eq!(test.source.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn fixture_sender_scenarios_pass_without_external_github() {
    // Arrange
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    let test = test_adapter(1024, None);
    let body = payload();
    let bad_signature = request(body, Some("sha256=00"), Some(DELIVERY_ID), Some("push"));
    let denied_body = br#"not json"#;
    let denied_signature = signature(CURRENT_SECRET, denied_body);
    let denied_event = request(
        denied_body,
        Some(&denied_signature),
        Some(DELIVERY_ID),
        Some("deployment_status"),
    );

    // Act
    let accepted = send(&test.adapter, signed_request(body)).await;
    let rejected_signature = send(&test.adapter, bad_signature).await;
    let rejected_event = send(&test.adapter, denied_event).await;

    // Assert
    assert_response_matches_fixture(&fixture, "accepted", &accepted);
    assert_response_matches_fixture(&fixture, "signature_rejected", &rejected_signature);
    assert_response_matches_fixture(&fixture, "event_rejected", &rejected_event);
}

#[tokio::test]
async fn secrets_headers_and_body_never_appear_in_errors() {
    // Arrange
    let test = test_adapter(1024, None);
    let sentinel = b"body-sentinel-must-not-leak";
    let request = request(
        sentinel,
        Some("sha256=wrong-signature-secret-sentinel"),
        Some(DELIVERY_ID),
        Some("push"),
    );

    // Act
    let (status, body) = send(&test.adapter, request).await;
    let serialized = body.to_string();

    // Assert
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(!serialized.contains("wrong-signature-secret-sentinel"));
    assert!(!serialized.contains("body-sentinel-must-not-leak"));
    assert!(!serialized.contains("flektor-test-github-current-secret"));
}

#[tokio::test]
async fn mismatch_response_does_not_echo_headers_or_body() {
    // Arrange
    let test = test_adapter(1024, None);
    let body = br#"{"private_marker":"body-marker-must-not-leak"}"#;
    let mut request = request_with(DELIVERY_ID, "push", body);
    request.headers_mut().insert(
        HeaderName::from_static("x-debug-marker"),
        HeaderValue::from_static("header-marker-must-not-leak"),
    );

    // Act
    let (status, response) = send(&test.adapter, request).await;
    let serialized = response.to_string();

    // Assert
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(response["code"], "GITHUB_EVENT_PAYLOAD_MISMATCH");
    assert_eq!(response["retryable"], false);
    assert!(!serialized.contains("body-marker-must-not-leak"));
    assert!(!serialized.contains("header-marker-must-not-leak"));
}

#[tokio::test]
async fn disallowed_installation_does_not_activate_the_source_binding() {
    // Arrange
    let installation = GitHubInstallation {
        json_pointer: "/installation/id".into(),
        allowed_ids: BTreeSet::from(["42".into()]),
    };
    let test = test_adapter(1024, Some(installation));
    let body = br#"{"installation":{"id":43}}"#;

    // Act
    let response = send(&test.adapter, signed_request(body)).await;

    // Assert
    let fixture: Value = serde_json::from_str(GITHUB_FIXTURE).expect("fixture");
    assert_response_matches_fixture(&fixture, "installation_rejected", &response);
    assert_eq!(test.bindings.calls.load(Ordering::SeqCst), 0);
    assert_eq!(test.source.calls.load(Ordering::SeqCst), 0);
}
