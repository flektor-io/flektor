use std::collections::BTreeMap;
use std::net::SocketAddr as NetSocketAddr;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use std::time::Instant;
use tokio::time::timeout as TimeTimeout;

use axum::body::{Body, to_bytes};
use axum::extract::ConnectInfo;
use axum::http::{
    HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode,
    header::{AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER},
};
use base64::Engine;
use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{NodeContext, Principal, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::workflow::{SourceBinding, SourceBindingRef, SourceBindingTarget};
use flektor_contracts::host::{HostLifecycleState, HostMode, HostReadinessHandle};
use flektor_contracts::ports::{
    IngestReceipt, IngressEnvelope, IngressError, RuntimeEventSource, RuntimePorts,
    SourceBindingRegistryPort,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex as AsyncMutex, Notify, watch};
use tower::ServiceExt;

use super::{
    AdapterConfigError, BearerProfile, CloudEvent, CloudEventError, CloudEventMediaType,
    CloudEventUri, CompiledBearer, CompiledGitHubProfile, GitHubEvent, GitHubProfile,
    GitHubSignatureFailure, HttpIngressAdapter, HttpIngressConfig, HttpIngressRoute,
    HttpIngressState, IngressLimits, IngressPeer, IngressProfile, MAX_ALLOWED_INGRESS_CONNECTIONS,
    MAX_ALLOWED_REMOTE_IPS, MAX_BODY_BYTES, MAX_GITHUB_BODY_BYTES, MAX_INGRESS_CONNECTIONS,
    MAX_ROUTES, MAX_SECRET_HANDLE_BYTES, RouteState, STANDARD, SecretWindow,
};

struct TestSecretResolver;

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        Ok(handle.as_bytes().to_vec())
    }
}

#[test]
fn rotated_secret_is_accepted_only_inside_the_window() {
    // Arrange
    let now = Utc::now();
    let current_secret = "github-current-secret-value-over-thirty-two-bytes";
    let next_secret = "github-next-secret-value-over-thirty-two-bytes";
    let profile = GitHubProfile {
        secrets: BearerProfile {
            current: SecretWindow {
                secret_handle: current_secret.into(),
                not_before: now - ChronoDuration::hours(1),
                not_after: now + ChronoDuration::hours(2),
            },
            next: Some(SecretWindow {
                secret_handle: next_secret.into(),
                not_before: now + ChronoDuration::minutes(15),
                not_after: now + ChronoDuration::minutes(45),
            }),
        },
        source: "urn:flektor:github:repo".into(),
        installation: None,
        events: BTreeMap::from([("push".into(), GitHubEvent::required(["/ref"]))]),
    };
    let compiled = CompiledGitHubProfile::compile(profile, &TestSecretResolver, now)
        .expect("compile rotation windows");
    let body = b"{}";
    let signature_for = |secret: &[u8]| {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC key");
        mac.update(body);
        format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
    };
    let next_signature = signature_for(next_secret.as_bytes());
    let current_signature = signature_for(current_secret.as_bytes());
    let headers_for = |signature: &str| {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("x-hub-signature-256"),
            HeaderValue::from_str(signature).expect("signature header"),
        );
        headers
    };
    let next_headers = headers_for(&next_signature);
    let current_headers = headers_for(&current_signature);

    // Act
    let next_during_window =
        compiled.verify_signature(&next_headers, body, now + ChronoDuration::minutes(30));
    let next_after_window =
        compiled.verify_signature(&next_headers, body, now + ChronoDuration::minutes(50));
    let current_after_expiry =
        compiled.verify_signature(&current_headers, body, now + ChronoDuration::hours(3));

    // Assert
    assert!(next_during_window.is_ok());
    assert!(matches!(
        next_after_window,
        Err(GitHubSignatureFailure::OutsideWindow)
    ));
    assert!(matches!(
        current_after_expiry,
        Err(GitHubSignatureFailure::OutsideWindow)
    ));
}

#[test]
fn github_rotation_overlap_cannot_exceed_24_hours() {
    // Arrange
    let now = Utc::now();
    let profile = GitHubProfile {
        secrets: BearerProfile {
            current: SecretWindow {
                secret_handle: "github-current-secret-value-over-thirty-two-bytes".into(),
                not_before: now - ChronoDuration::hours(1),
                not_after: now + ChronoDuration::hours(48),
            },
            next: Some(SecretWindow {
                secret_handle: "github-next-secret-value-over-thirty-two-bytes".into(),
                not_before: now - ChronoDuration::minutes(1),
                not_after: now + ChronoDuration::hours(49),
            }),
        },
        source: "urn:flektor:github:repo".into(),
        installation: None,
        events: BTreeMap::from([("push".into(), GitHubEvent::required(["/ref"]))]),
    };

    // Act
    let result = CompiledGitHubProfile::compile(profile, &TestSecretResolver, now);

    // Assert
    assert_eq!(result.err(), Some(AdapterConfigError::Invalid));
}

#[test]
fn github_routes_accept_the_25_mib_body_limit() {
    // Arrange
    let mut route = route(None);
    route.limits.max_body_bytes = MAX_GITHUB_BODY_BYTES;

    // Act
    let github_limit = route.validate(MAX_GITHUB_BODY_BYTES);
    let cloud_events_limit = route.validate(MAX_BODY_BYTES);
    route.limits.max_body_bytes = MAX_GITHUB_BODY_BYTES + 1;
    let above_github_limit = route.validate(MAX_GITHUB_BODY_BYTES);

    // Assert
    assert_eq!(github_limit, Ok(()));
    assert_eq!(cloud_events_limit, Err(AdapterConfigError::Invalid));
    assert_eq!(above_github_limit, Err(AdapterConfigError::Invalid));
}

struct TestSource {
    duplicate: AtomicBool,
    calls: AtomicUsize,
    envelopes: AsyncMutex<Vec<IngressEnvelope>>,
}

struct DelayedSource {
    entered: Notify,
    release: Notify,
}

struct UnavailableSource;

#[async_trait::async_trait]
impl RuntimeEventSource for DelayedSource {
    async fn ingest(
        &self,
        _context: &NodeContext,
        _binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(IngestReceipt {
            delivery_id: envelope.effective_delivery_id()?,
            duplicate: false,
            delivered_waits: 0,
        })
    }
}

#[async_trait::async_trait]
impl RuntimeEventSource for UnavailableSource {
    async fn ingest(
        &self,
        _context: &NodeContext,
        _binding: SourceBindingRef,
        _envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        Err(IngressError::Unavailable)
    }
}

#[async_trait::async_trait]
impl RuntimeEventSource for TestSource {
    async fn ingest(
        &self,
        _context: &NodeContext,
        _binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.envelopes.lock().await.push(envelope.clone());
        Ok(IngestReceipt {
            delivery_id: envelope.effective_delivery_id()?,
            duplicate: self.duplicate.load(Ordering::SeqCst),
            delivered_waits: 0,
        })
    }
}

struct TestBindings {
    active: AtomicBool,
}

#[async_trait::async_trait]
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
        Ok(if self.active.load(Ordering::SeqCst) {
            vec![SourceBinding {
                scope: ProductScope::new("org", "project", "test").expect("scope"),
                binding_id: "orders".into(),
                source_kind: "http".into(),
                topic: "orders".into(),
                revision: 2,
                target: SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "order-created".into(),
                },
                enabled: true,
            }]
        } else {
            Vec::new()
        })
    }
}

fn route(bearer: Option<BearerProfile>) -> HttpIngressRoute {
    HttpIngressRoute {
        path: "/events/orders".into(),
        scope: ProductScope::new("org", "project", "test").expect("scope"),
        binding_id: "orders".into(),
        principal: Principal::anonymous(),
        limits: IngressLimits::default(),
        allowed_remote_ips: Vec::new(),
        bearer,
    }
}

fn adapter(source: Arc<TestSource>, route: HttpIngressRoute) -> HttpIngressAdapter {
    HttpIngressAdapter::new(
        HttpIngressConfig::loopback("127.0.0.1:0".parse().expect("address"), vec![route]),
        source,
        Arc::new(TestBindings {
            active: AtomicBool::new(true),
        }),
        &TestSecretResolver,
    )
    .expect("adapter")
}

#[tokio::test]
async fn ingress_listener_connections_are_visible_in_host_status() {
    // Arrange
    let (_lifecycle_sender, lifecycle) = watch::channel(HostLifecycleState::Started);
    let readiness = HostReadinessHandle::new(
        RuntimePorts::default(),
        HostMode::Production,
        lifecycle,
        Vec::new(),
    );
    let adapter = adapter(
        Arc::new(TestSource {
            duplicate: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            envelopes: AsyncMutex::new(Vec::new()),
        }),
        route(None),
    )
    .with_host_readiness_handle(&readiness);
    let _permit = adapter
        .connection_budget
        .try_acquire()
        .expect("ingress connection");

    // Act
    let status = readiness.readiness().await;

    // Assert
    assert_eq!(status.listener_connections.get("ingress"), Some(&1));
}

fn request(body: &str) -> Request<Body> {
    let mut request = Request::post("/events/orders")
        .header(CONTENT_TYPE, "application/cloudevents+json")
        .body(Body::from(body.to_owned()))
        .expect("request");
    request.extensions_mut().insert(ConnectInfo(IngressPeer(
        "127.0.0.1:43000".parse::<NetSocketAddr>().expect("peer"),
    )));
    request
}

#[test]
fn delivery_identity_uses_length_prefixed_scope_and_event_identity() {
    // Arrange
    let scope = ProductScope::new("org", "project", "test").expect("scope");

    // Act
    let first = HttpIngressState::delivery_id(&scope, "orders", "https://a", "bc");
    let second = HttpIngressState::delivery_id(&scope, "orders", "https://ab", "c");

    // Assert
    assert_ne!(first, second);
    assert!(first.starts_with("sha256:"));
    assert_eq!(first.len(), 71);
}

#[test]
fn bearer_rotation_checks_both_tokens_and_their_windows() {
    // Arrange
    let now = Utc::now();
    let profile = BearerProfile {
        current: SecretWindow {
            secret_handle: "a".repeat(40),
            not_before: now - ChronoDuration::minutes(1),
            not_after: now + ChronoDuration::minutes(1),
        },
        next: Some(SecretWindow {
            secret_handle: "b".repeat(40),
            not_before: now + ChronoDuration::minutes(1),
            not_after: now + ChronoDuration::minutes(5),
        }),
    };
    let auth = CompiledBearer::compile(profile, &TestSecretResolver, now).expect("profile");
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        format!("Bearer {}", "a".repeat(40))
            .parse()
            .expect("header"),
    );

    // Act
    let current_is_valid = auth.permits(&headers, now);
    let next_is_early = auth.permits(
        &HeaderMap::from_iter([(
            "authorization".parse().expect("name"),
            format!("Bearer {}", "b".repeat(40)).parse().expect("value"),
        )]),
        now,
    );
    let next_headers = HeaderMap::from_iter([(
        "authorization".parse().expect("name"),
        format!("Bearer {}", "b".repeat(40)).parse().expect("value"),
    )]);
    let next_is_valid = auth.permits(&next_headers, now + ChronoDuration::minutes(2));
    let current_is_expired = auth.permits(&headers, now + ChronoDuration::minutes(2));
    let next_is_expired = auth.permits(&next_headers, now + ChronoDuration::minutes(5));
    let absent_is_valid = auth.permits(&HeaderMap::new(), now);
    headers.append(
        AUTHORIZATION,
        format!("Bearer {}", "b".repeat(40))
            .parse()
            .expect("header"),
    );
    let repeated_is_valid = auth.permits(&headers, now);

    // Assert
    assert!(current_is_valid);
    assert!(!next_is_early);
    assert!(next_is_valid);
    assert!(!current_is_expired);
    assert!(!next_is_expired);
    assert!(!absent_is_valid);
    assert!(!repeated_is_valid);
}

#[test]
fn bearer_rejects_a_reused_current_and_next_secret() {
    // Arrange
    let now = Utc::now();
    let profile = BearerProfile {
        current: SecretWindow {
            secret_handle: "x".repeat(40),
            not_before: now - ChronoDuration::minutes(1),
            not_after: now + ChronoDuration::minutes(1),
        },
        next: Some(SecretWindow {
            secret_handle: "x".repeat(40),
            not_before: now,
            not_after: now + ChronoDuration::minutes(5),
        }),
    };

    // Act
    let result = CompiledBearer::compile(profile, &TestSecretResolver, now);

    // Assert
    assert_eq!(
        result.err().expect("invalid config"),
        AdapterConfigError::Invalid
    );
}

#[test]
fn bearer_credentials_cannot_be_reused_across_route_boundaries() {
    // Arrange
    let now = Utc::now();
    let window = |secret: char| SecretWindow {
        secret_handle: secret.to_string().repeat(40),
        not_before: now - ChronoDuration::minutes(1),
        not_after: now + ChronoDuration::minutes(5),
    };
    let profiles = [('a', 'c'), ('b', 'c'), ('c', 'a'), ('c', 'b'), ('c', 'd')];
    let configs = profiles.map(|(current, next)| {
        let first = route(Some(BearerProfile {
            current: window('a'),
            next: Some(window('b')),
        }));
        let mut second = route(Some(BearerProfile {
            current: window(current),
            next: Some(window(next)),
        }));
        second.path = "/events/another".into();
        second.scope = ProductScope::new("another", "project", "test").expect("scope");
        HttpIngressConfig::loopback("127.0.0.1:0".parse().expect("address"), vec![first, second])
    });

    // Act
    let accepted = configs.map(|config| {
        HttpIngressAdapter::new(
            config,
            Arc::new(TestSource {
                duplicate: AtomicBool::new(false),
                calls: AtomicUsize::new(0),
                envelopes: AsyncMutex::new(Vec::new()),
            }),
            Arc::new(TestBindings {
                active: AtomicBool::new(true),
            }),
            &TestSecretResolver,
        )
        .is_ok()
    });

    // Assert
    assert_eq!(accepted, [false, false, false, false, true]);
}

#[test]
fn structured_cloudevents_preserve_data_content_type_and_attributes() {
    // Arrange
    let headers = HeaderMap::from_iter([(
        CONTENT_TYPE,
        "application/cloudevents+json"
            .parse()
            .expect("content type"),
    )]);
    let body = br#"{"specversion":"1.0","id":"evt-1","source":"urn:orders","type":"order.created","subject":"order-1","xregion":"west","datacontenttype":"application/json","data":{"order":7}}"#;

    // Act
    let event = CloudEvent::parse(&headers, body).expect("CloudEvent");

    // Assert
    assert_eq!(event.id, "evt-1");
    assert_eq!(
        event.payload.get("dataContentType"),
        Some(&json!("application/json"))
    );
    assert_eq!(
        event
            .payload
            .get("attributes")
            .and_then(Value::as_object)
            .and_then(|attributes| attributes.get("xregion")),
        Some(&json!("west"))
    );
}

#[test]
fn structured_binary_payload_is_bounded_by_body_instead_of_attribute_size() {
    // Arrange
    let headers = HeaderMap::from_iter([(
        CONTENT_TYPE,
        "application/cloudevents+json"
            .parse()
            .expect("content type"),
    )]);
    let encoded = STANDARD.encode([0x7f; 1024]);
    let body = serde_json::to_vec(&json!({
        "specversion": "1.0", "id": "i", "source": "urn:orders", "type": "t",
        "datacontenttype": "application/octet-stream", "data_base64": encoded,
    }))
    .expect("body");

    // Act
    let event = CloudEvent::parse(&headers, &body).expect("large binary payload");

    // Assert
    assert_eq!(event.payload["dataBase64"], encoded);
}

#[test]
fn structured_body_is_authoritative_when_metadata_headers_are_replicated() {
    // Arrange
    let headers = HeaderMap::from_iter([
        (
            CONTENT_TYPE,
            "application/cloudevents+json"
                .parse()
                .expect("content type"),
        ),
        (
            "ce-id".parse().expect("name"),
            "transport-copy".parse().expect("value"),
        ),
        (
            "ce-source".parse().expect("name"),
            "urn:transport".parse().expect("value"),
        ),
    ]);
    let body = br#"{"specversion":"1.0","id":"body-id","source":"urn:body","type":"t"}"#;

    // Act
    let event = CloudEvent::parse(&headers, body).expect("structured event");

    // Assert
    assert_eq!(event.id, "body-id");
    assert_eq!(event.source, "urn:body");
}

#[test]
fn binary_headers_decode_once_and_match_the_structured_identity() {
    // Arrange
    let structured_headers = HeaderMap::from_iter([(
        CONTENT_TYPE,
        "application/cloudevents+json"
            .parse()
            .expect("content type"),
    )]);
    let structured_body = serde_json::to_vec(&json!({
        "specversion": "1.0", "id": "event € %20", "source": "/orders%2Fnew", "type": "t",
    }))
    .expect("body");
    let binary_headers = HeaderMap::from_iter([
        (
            "ce-specversion".parse().expect("name"),
            "1.0".parse().expect("value"),
        ),
        (
            "ce-id".parse().expect("name"),
            "event%20%e2%82%ac%20%2520".parse().expect("value"),
        ),
        (
            "ce-source".parse().expect("name"),
            "/orders%252Fnew".parse().expect("value"),
        ),
        (
            "ce-type".parse().expect("name"),
            "t".parse().expect("value"),
        ),
        (
            "ce-subject".parse().expect("name"),
            r#""a\"b\\c""#.parse().expect("value"),
        ),
    ]);
    let scope = ProductScope::new("org", "project", "test").expect("scope");

    // Act
    let structured = CloudEvent::parse(&structured_headers, &structured_body).expect("structured");
    let binary = CloudEvent::parse(&binary_headers, b"").expect("binary");

    // Assert
    assert_eq!(binary.id, structured.id);
    assert_eq!(binary.source, structured.source);
    assert_eq!(binary.payload["attributes"]["subject"], "a\"b\\c");
    assert_eq!(
        HttpIngressState::delivery_id(&scope, "orders", &binary.source, &binary.id),
        HttpIngressState::delivery_id(&scope, "orders", &structured.source, &structured.id),
    );
}

#[test]
fn binary_header_encoding_rejects_invalid_utf8_controls_and_quoting() {
    // Arrange
    let invalid = [
        "%",
        "%0",
        "%gg",
        "%C0%A0",
        "%ff",
        "%0A",
        "%C2%85",
        "%EF%B7%90",
        "a\"b",
        "\"unterminated",
        "\"a\"b\"",
        "\"a\\\"",
    ];

    // Act
    let rejected = invalid.map(|value| CloudEvent::decode_attribute_header(value).is_err());

    // Assert
    assert!(rejected.into_iter().all(|rejected| rejected));
}

#[test]
fn attribute_size_limit_applies_after_transport_decoding() {
    // Arrange
    let at_limit = "%41".repeat(256);
    let over_limit = "%41".repeat(257);

    // Act
    let accepted = CloudEvent::decode_attribute_header(&at_limit);
    let rejected = CloudEvent::decode_attribute_header(&over_limit);

    // Assert
    assert_eq!(accepted, Ok("A".repeat(256)));
    assert_eq!(rejected, Err(CloudEventError::Invalid));
}

#[test]
fn binary_core_attributes_and_repeated_cloud_event_prefixes_are_rejected() {
    // Arrange
    let base = HeaderMap::from_iter([
        (
            "ce-specversion".parse().expect("name"),
            "1.0".parse().expect("value"),
        ),
        (
            "ce-id".parse().expect("name"),
            "event".parse().expect("value"),
        ),
        (
            "ce-source".parse().expect("name"),
            "urn:orders".parse().expect("value"),
        ),
        (
            "ce-type".parse().expect("name"),
            "t".parse().expect("value"),
        ),
    ]);
    let invalid = [
        ("ce-source", "bad%20source"),
        ("ce-dataschema", "/relative-schema"),
        ("ce-subject", ""),
        ("ce-ce-id", "another-id"),
    ];
    let headers = invalid.map(|(name, value)| {
        let mut headers = base.clone();
        headers.insert(
            name.parse::<HeaderName>().expect("name"),
            value.parse().expect("value"),
        );
        headers
    });

    // Act
    let rejected = headers.map(|headers| CloudEvent::parse(&headers, b"").is_err());

    // Assert
    assert!(rejected.into_iter().all(|rejected| rejected));
}

#[test]
fn core_and_optional_attributes_validate_their_declared_types() {
    // Arrange
    let headers = HeaderMap::from_iter([(
        CONTENT_TYPE,
        "application/cloudevents+json"
            .parse()
            .expect("content type"),
    )]);
    let invalid = [
        ("source", json!("bad source")),
        ("source", json!("urn:bad%zz")),
        ("source", json!("https://[invalid]/")),
        ("dataschema", json!("")),
        ("dataschema", json!("/relative-schema")),
        ("dataschema", json!("https://example.com/schema#fragment")),
        ("subject", json!("")),
        ("datacontenttype", json!("garbage")),
        ("datacontenttype", json!("application/json; charset=")),
        ("xregion", json!("line\nfeed")),
        ("xregion", json!("\u{fdd0}")),
        ("id", json!("\u{10ffff}")),
    ];
    let bodies = invalid.map(|(attribute, value)| {
        let mut event = json!({
            "specversion": "1.0", "id": "i", "source": "urn:orders", "type": "t",
        });
        event[attribute] = value;
        serde_json::to_vec(&event).expect("body")
    });

    // Act
    let rejected = bodies.map(|body| CloudEvent::parse(&headers, &body).is_err());

    // Assert
    assert!(rejected.into_iter().all(|rejected| rejected));
}

#[test]
fn uri_references_and_absolute_schema_uris_follow_rfc3986_without_normalizing() {
    // Arrange
    let sources = [
        "urn:orders",
        "/relative/path",
        "relative/path",
        "../orders",
        "?page=2",
        "#fragment",
        "https://user:pass@[::1]:443/a%2Fb?x=%20#part",
        "//example.com/path",
        "urn:",
    ];
    let schemas = [
        "urn:schema:orders",
        "https://example.com/schema",
        "file:///schema.json",
    ];
    let invalid = [
        "1invalid:scheme",
        "http://[::1",
        "http://[vG.host]/",
        "http://host:port/",
        "a%2",
        "http://host/[]",
        "http://user@@host/",
        "http://host/#a#b",
        "é",
    ];

    // Act
    let valid_sources = sources.map(CloudEventUri::is_reference);
    let valid_schemas = schemas.map(CloudEventUri::is_absolute);
    let rejected = invalid.map(|value| !CloudEventUri::is_reference(value));

    // Assert
    assert!(valid_sources.into_iter().all(|valid| valid));
    assert!(valid_schemas.into_iter().all(|valid| valid));
    assert!(rejected.into_iter().all(|rejected| rejected));
}

#[test]
fn media_types_validate_tokens_and_quoted_parameters() {
    // Arrange
    let valid = [
        "application/json",
        "Application/CloudEvents+Json; charset=UTF-8",
        r#"text/plain; note="a;b\"c"; charset="utf-8""#,
    ];
    let invalid = [
        "",
        "application",
        "/json",
        "application/",
        "application/json/extra",
        "application/json;",
        "application/json; charset=",
        "application/json; x=bad value",
        "application/json; x=\"unterminated",
        "application/json; x=\"ok\"trailing",
    ];

    // Act
    let accepted = valid.map(|value| CloudEventMediaType::parse(value).is_ok());
    let rejected = invalid.map(|value| CloudEventMediaType::parse(value).is_err());

    // Assert
    assert!(accepted.into_iter().all(|accepted| accepted));
    assert!(rejected.into_iter().all(|rejected| rejected));
}

#[test]
fn structured_batch_and_identity_overrides_are_rejected() {
    // Arrange
    let headers = HeaderMap::from_iter([(
        CONTENT_TYPE,
        "application/cloudevents+json"
            .parse()
            .expect("content type"),
    )]);

    // Act
    let batch = CloudEvent::parse(&headers, br#"[{"specversion":"1.0"}]"#);
    let override_attribute = CloudEvent::parse(
        &headers,
        br#"{"specversion":"1.0","id":"i","source":"s","type":"t","tenant":"other"}"#,
    );

    // Assert
    assert_eq!(batch.err(), Some(CloudEventError::Invalid));
    assert_eq!(override_attribute.err(), Some(CloudEventError::Invalid));
}

#[test]
fn structured_content_types_times_and_extension_types_are_validated() {
    // Arrange
    let headers = HeaderMap::from_iter([(
        CONTENT_TYPE,
        "application/cloudevents+json"
            .parse()
            .expect("content type"),
    )]);
    let invalid_opaque_data = br#"{"specversion":"1.0","id":"i","source":"s","type":"t","datacontenttype":"application/xml","data":{"not":"opaque"}}"#;
    let invalid_time =
        br#"{"specversion":"1.0","id":"i","source":"s","type":"t","time":"yesterday"}"#;
    let invalid_extension =
        br#"{"specversion":"1.0","id":"i","source":"s","type":"t","xregion":{"nested":true}}"#;
    let nullable_subject = br#"{"specversion":"1.0","id":"i","source":"s","type":"t","subject":null,"data":"<x/>","datacontenttype":"application/xml"}"#;

    // Act
    let opaque_data = CloudEvent::parse(&headers, invalid_opaque_data);
    let time = CloudEvent::parse(&headers, invalid_time);
    let extension = CloudEvent::parse(&headers, invalid_extension);
    let nullable = CloudEvent::parse(&headers, nullable_subject);

    // Assert
    assert_eq!(opaque_data.err(), Some(CloudEventError::Invalid));
    assert_eq!(time.err(), Some(CloudEventError::Invalid));
    assert_eq!(extension.err(), Some(CloudEventError::Invalid));
    assert_eq!(
        nullable.expect("nullable optional attribute").occurred_at,
        None
    );
}

#[tokio::test]
async fn structured_delivery_returns_only_after_source_receipt_and_uses_canonical_id() {
    // Arrange
    let source = Arc::new(TestSource {
        duplicate: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        envelopes: AsyncMutex::new(Vec::new()),
    });
    let app = adapter(Arc::clone(&source), route(None)).router();
    let body = r#"{"specversion":"1.0","id":"evt-1","source":"urn:orders","type":"order.created","data":{"order":7}}"#;

    // Act
    let response = app.oneshot(request(body)).await.expect("response");
    let status = response.status();
    let response_body = to_bytes(response.into_body(), 4096).await.expect("body");
    let receipt: Value = serde_json::from_slice(&response_body).expect("receipt");
    let envelopes = source.envelopes.lock().await;

    // Assert
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    assert_eq!(receipt["contractVersion"], 1);
    assert_eq!(receipt["deliveryId"], envelopes[0].delivery_id);
    assert_eq!(envelopes[0].event.event_id, envelopes[0].delivery_id);
    assert_eq!(envelopes[0].partition_key, "orders");
    assert!(
        envelopes[0]
            .has_external_delivery_id()
            .expect("delivery identity")
    );
}

#[tokio::test]
async fn transient_source_failure_returns_retryable_service_unavailable() {
    // Arrange
    let app = HttpIngressAdapter::new(
        HttpIngressConfig::loopback("127.0.0.1:0".parse().expect("address"), vec![route(None)]),
        Arc::new(UnavailableSource),
        Arc::new(TestBindings {
            active: AtomicBool::new(true),
        }),
        &TestSecretResolver,
    )
    .expect("adapter")
    .router();
    let request_body = r#"{"specversion":"1.0","id":"evt-unavailable","source":"urn:orders","type":"order.created"}"#;

    // Act
    let response = app.oneshot(request(request_body)).await.expect("response");
    let retry_after = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4096).await.expect("body");
    let error: Value = serde_json::from_slice(&bytes).expect("error body");

    // Assert
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(retry_after.as_deref(), Some("1"));
    assert_eq!(error["code"], "SOURCE_UNAVAILABLE");
    assert_eq!(error["retryable"], true);
}

#[tokio::test]
async fn repeated_http_delivery_returns_the_same_receipt_with_duplicate_status() {
    // Arrange
    let source = Arc::new(TestSource {
        duplicate: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        envelopes: AsyncMutex::new(Vec::new()),
    });
    let app = adapter(Arc::clone(&source), route(None)).router();
    let body = r#"{"specversion":"1.0","id":"evt-1","source":"urn:orders","type":"order.created","data":{"order":7}}"#;

    // Act
    let first = app
        .clone()
        .oneshot(request(body))
        .await
        .expect("first response");
    let first_status = first.status();
    let first_body = to_bytes(first.into_body(), 4096).await.expect("first body");
    source.duplicate.store(true, Ordering::SeqCst);
    let repeated = app.oneshot(request(body)).await.expect("retry response");
    let repeated_status = repeated.status();
    let repeated_body = to_bytes(repeated.into_body(), 4096)
        .await
        .expect("retry body");

    // Assert
    assert_eq!(first_status, StatusCode::ACCEPTED);
    assert_eq!(repeated_status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&first_body).expect("first receipt"),
        serde_json::from_slice::<Value>(&repeated_body).expect("retry receipt")
    );
}

#[test]
fn binary_cloudevents_preserve_raw_body_and_content_type() {
    // Arrange
    let headers = HeaderMap::from_iter([
        (
            CONTENT_TYPE,
            "application/octet-stream".parse().expect("content type"),
        ),
        (
            "ce-specversion".parse().expect("header"),
            "1.0".parse().expect("value"),
        ),
        (
            "ce-id".parse().expect("header"),
            "evt-2".parse().expect("value"),
        ),
        (
            "ce-source".parse().expect("header"),
            "urn:binary".parse().expect("value"),
        ),
        (
            "ce-type".parse().expect("header"),
            "blob.received".parse().expect("value"),
        ),
        (
            "ce-xregion".parse().expect("header"),
            "west".parse().expect("value"),
        ),
    ]);
    let body = [0, 255, 23, 4];

    // Act
    let event = CloudEvent::parse(&headers, &body).expect("binary CloudEvent");

    // Assert
    assert_eq!(event.id, "evt-2");
    assert_eq!(
        event.payload.get("dataBase64"),
        Some(&json!(STANDARD.encode(body)))
    );
    assert_eq!(
        event.payload.get("dataContentType"),
        Some(&json!("application/octet-stream"))
    );
    assert_eq!(
        event
            .payload
            .get("attributes")
            .and_then(Value::as_object)
            .and_then(|attributes| attributes.get("xregion")),
        Some(&json!("west"))
    );
}

#[test]
fn binary_cloudevents_without_content_type_preserve_opaque_data() {
    // Arrange
    let headers = HeaderMap::from_iter([
        (
            "ce-specversion".parse().expect("header"),
            "1.0".parse().expect("value"),
        ),
        (
            "ce-id".parse().expect("header"),
            "evt-2".parse().expect("value"),
        ),
        (
            "ce-source".parse().expect("header"),
            "urn:binary".parse().expect("value"),
        ),
        (
            "ce-type".parse().expect("header"),
            "blob.received".parse().expect("value"),
        ),
    ]);
    let body = [0, 255, 23, 4];

    // Act
    let event = CloudEvent::parse(&headers, &body).expect("CloudEvent without data type");

    // Assert
    assert_eq!(
        event.payload.get("dataBase64"),
        Some(&json!(STANDARD.encode(body)))
    );
    assert!(!event.payload.contains_key("dataContentType"));
}

#[test]
fn binary_cloudevents_reject_a_duplicate_content_type_attribute_header() {
    // Arrange
    let headers = HeaderMap::from_iter([
        (
            CONTENT_TYPE,
            "application/octet-stream".parse().expect("content type"),
        ),
        (
            "ce-specversion".parse().expect("header"),
            "1.0".parse().expect("value"),
        ),
        (
            "ce-id".parse().expect("header"),
            "evt-2".parse().expect("value"),
        ),
        (
            "ce-source".parse().expect("header"),
            "urn:binary".parse().expect("value"),
        ),
        (
            "ce-type".parse().expect("header"),
            "blob.received".parse().expect("value"),
        ),
        (
            "ce-datacontenttype".parse().expect("header"),
            "application/xml".parse().expect("value"),
        ),
    ]);

    // Act
    let result = CloudEvent::parse(&headers, b"<event/>");

    // Assert
    assert_eq!(result.err(), Some(CloudEventError::Invalid));
}

#[tokio::test]
async fn oversized_body_is_rejected_before_source_ingest() {
    // Arrange
    let source = Arc::new(TestSource {
        duplicate: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        envelopes: AsyncMutex::new(Vec::new()),
    });
    let mut config = route(None);
    config.limits.max_body_bytes = 4;
    let app = adapter(Arc::clone(&source), config).router();

    // Act
    let response = app
        .clone()
        .oneshot(request("not-json"))
        .await
        .expect("response");

    // Assert
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(source.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn disabled_binding_is_hidden_and_reactivation_resumes_ingress() {
    // Arrange
    let source = Arc::new(TestSource {
        duplicate: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        envelopes: AsyncMutex::new(Vec::new()),
    });
    let bindings = Arc::new(TestBindings {
        active: AtomicBool::new(false),
    });
    let app = HttpIngressAdapter::new(
        HttpIngressConfig::loopback("127.0.0.1:0".parse().expect("address"), vec![route(None)]),
        source.clone(),
        bindings.clone(),
        &TestSecretResolver,
    )
    .expect("adapter")
    .router();

    // Act
    let response = app
        .clone()
        .oneshot(request("not-json"))
        .await
        .expect("response");
    let disabled_status = response.status();
    let bytes = to_bytes(response.into_body(), 4096).await.expect("body");
    let error: Value = serde_json::from_slice(&bytes).expect("error");
    bindings.active.store(true, Ordering::SeqCst);
    let reactivated = app
        .oneshot(request(
            r#"{"specversion":"1.0","id":"evt-reactivated","source":"urn:orders","type":"order.created"}"#,
        ))
        .await
        .expect("reactivated response");

    // Assert
    assert_eq!(disabled_status, StatusCode::NOT_FOUND);
    assert_eq!(error["code"], "SOURCE_NOT_FOUND");
    assert_eq!(reactivated.status(), StatusCode::ACCEPTED);
    assert_eq!(source.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn shutdown_rejects_pending_requests_without_ingesting_them() {
    // Arrange
    let source = Arc::new(TestSource {
        duplicate: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        envelopes: AsyncMutex::new(Vec::new()),
    });
    let adapter = adapter(Arc::clone(&source), route(None));
    let state = Arc::clone(&adapter.state);
    let app = adapter.router();
    state.stop_accepting.cancel();

    // Act
    let response = app.oneshot(request("not-json")).await.expect("response");

    // Assert
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(source.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn route_concurrency_limit_rejects_excess_requests_immediately() {
    // Arrange
    let source = Arc::new(DelayedSource {
        entered: Notify::new(),
        release: Notify::new(),
    });
    let mut route = route(None);
    route.limits.max_concurrency = 1;
    let app = HttpIngressAdapter::new(
        HttpIngressConfig::loopback("127.0.0.1:0".parse().expect("address"), vec![route]),
        source.clone(),
        Arc::new(TestBindings {
            active: AtomicBool::new(true),
        }),
        &TestSecretResolver,
    )
    .expect("adapter")
    .router();
    let body = r#"{"specversion":"1.0","id":"evt-concurrency","source":"urn:orders","type":"order.created"}"#;
    let first_app = app.clone();

    // Act
    let first = tokio::spawn(async move {
        first_app
            .oneshot(request(body))
            .await
            .expect("first response")
    });
    source.entered.notified().await;
    let excess = app.oneshot(request(body)).await.expect("excess response");
    source.release.notify_one();
    let accepted = first.await.expect("first request");

    // Assert
    assert_eq!(excess.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(accepted.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn shutdown_drains_an_in_flight_durable_receipt_within_grace() {
    // Arrange
    let source = Arc::new(DelayedSource {
        entered: Notify::new(),
        release: Notify::new(),
    });
    let adapter = HttpIngressAdapter::new(
        HttpIngressConfig::loopback("127.0.0.1:0".parse().expect("address"), vec![route(None)]),
        source.clone(),
        Arc::new(TestBindings {
            active: AtomicBool::new(true),
        }),
        &TestSecretResolver,
    )
    .expect("adapter");
    let running = adapter.bind().await.expect("listener");
    let stop_signal = running.state.stop_accepting.clone();
    let local_addr = running.local_addr();
    let mut stream = TcpStream::connect(local_addr).await.expect("connect");
    let body =
        r#"{"specversion":"1.0","id":"evt-drain","source":"urn:orders","type":"order.created"}"#;
    let request = format!(
        "POST /events/orders HTTP/1.1\r\nHost: {local_addr}\r\nContent-Type: application/cloudevents+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .await
        .expect("send request");
    source.entered.notified().await;

    // Act
    let shutdown = tokio::spawn(async move { running.shutdown(Duration::from_secs(5)).await });
    stop_signal.cancelled().await;
    source.release.notify_one();
    let mut response = Vec::new();
    TimeTimeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .expect("response deadline")
        .expect("read response");
    let shutdown_result = shutdown.await.expect("shutdown task");

    // Assert
    assert!(response.starts_with(b"HTTP/1.1 202"));
    assert_eq!(shutdown_result, Ok(()));
}

#[tokio::test]
async fn auth_failure_hides_binding_and_does_not_read_or_ingest_body() {
    // Arrange
    let source = Arc::new(TestSource {
        duplicate: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        envelopes: AsyncMutex::new(Vec::new()),
    });
    let now = Utc::now();
    let bearer = BearerProfile {
        current: SecretWindow {
            secret_handle: "s".repeat(40),
            not_before: now - ChronoDuration::minutes(1),
            not_after: now + ChronoDuration::minutes(5),
        },
        next: None,
    };
    let app = adapter(Arc::clone(&source), route(Some(bearer))).router();
    let mut request = request("not-json");
    request.headers_mut().insert(
        AUTHORIZATION,
        "Bearer raw-secret-value".parse().expect("authorization"),
    );

    // Act
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4096).await.expect("body");
    let error: Value = serde_json::from_slice(&bytes).expect("error");

    // Assert
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(error["code"], "AUTHENTICATION_FAILED");
    assert!(!error.to_string().contains("raw-secret-value"));
    assert_eq!(source.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn http_receipt_and_error_contracts_match_versioned_fixtures() {
    // Arrange
    let fixture: Value = serde_json::from_str(include_str!(
        "../tests/fixtures/ingress-http/http-contract-v1.json"
    ))
    .expect("HTTP contract fixture");
    let errors = [
        (400, "INVALID_CLOUD_EVENT", false),
        (401, "AUTHENTICATION_FAILED", false),
        (403, "NETWORK_POLICY_DENIED", false),
        (404, "SOURCE_NOT_FOUND", false),
        (404, "ENDPOINT_NOT_FOUND", false),
        (405, "METHOD_NOT_ALLOWED", false),
        (409, "SOURCE_DIGEST_CONFLICT", false),
        (413, "PAYLOAD_TOO_LARGE", false),
        (415, "UNSUPPORTED_MEDIA_TYPE", false),
        (429, "RATE_LIMITED", true),
        (503, "SOURCE_UNAVAILABLE", true),
        (504, "DEADLINE_EXCEEDED", true),
    ];
    let receipt = IngestReceipt {
        delivery_id: format!("sha256:{}", "0".repeat(64)),
        duplicate: false,
        delivered_waits: 2,
    };

    // Act
    let accepted = HttpIngressState::receipt(receipt.clone(), Instant::now());
    let accepted_status = accepted.status();
    let accepted_body = to_bytes(accepted.into_body(), 4096)
        .await
        .expect("accepted body");
    let accepted_body: Value = serde_json::from_slice(&accepted_body).expect("receipt");
    let duplicate = HttpIngressState::receipt(
        IngestReceipt {
            duplicate: true,
            ..receipt
        },
        Instant::now(),
    );
    let duplicate_status = duplicate.status();
    let duplicate_body = to_bytes(duplicate.into_body(), 4096)
        .await
        .expect("duplicate body");
    let duplicate_body: Value = serde_json::from_slice(&duplicate_body).expect("receipt");
    let mut actual_errors = Vec::new();
    for (status, code, retryable) in errors {
        let response = HttpIngressState::rejection(
            StatusCode::from_u16(status).expect("fixture status"),
            code,
            retryable,
            Instant::now(),
        );
        let actual_status = response.status().as_u16();
        let actual_retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let body = to_bytes(response.into_body(), 4096)
            .await
            .expect("error body");
        let body: Value = serde_json::from_slice(&body).expect("error contract");
        actual_errors.push(json!({
            "status": actual_status,
            "body": body,
            "retryAfter": actual_retry_after,
        }));
    }

    // Assert
    assert_eq!(accepted_status.as_u16(), fixture["accepted"]["status"]);
    assert_eq!(accepted_body, fixture["accepted"]["body"]);
    assert_eq!(duplicate_status.as_u16(), fixture["duplicate"]["status"]);
    assert_eq!(duplicate_body, fixture["duplicate"]["body"]);
    assert_eq!(fixture["contractVersion"], 1);
    for (index, actual) in actual_errors.iter().enumerate() {
        let expected = &fixture["errors"][index];
        assert_eq!(actual["status"], expected["status"]);
        assert_eq!(
            actual["body"],
            json!({
                "contractVersion": fixture["contractVersion"],
                "code": expected["code"],
                "retryable": expected["retryable"],
            }),
        );
        assert_eq!(
            actual["retryAfter"].as_str().is_some(),
            expected["retryable"]
        );
    }
}

#[tokio::test]
async fn unknown_paths_and_methods_use_the_versioned_error_contract() {
    // Arrange
    let source = Arc::new(TestSource {
        duplicate: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        envelopes: AsyncMutex::new(Vec::new()),
    });
    let app = adapter(Arc::clone(&source), route(None)).router();
    let mut method_request = request("");
    *method_request.method_mut() = Method::GET;
    let unknown_request = Request::post("/unknown")
        .body(Body::empty())
        .expect("unknown route request");

    // Act
    let method_response = app
        .clone()
        .oneshot(method_request)
        .await
        .expect("method response");
    let method_status = method_response.status();
    let method_body = to_bytes(method_response.into_body(), 4096)
        .await
        .expect("method body");
    let unknown_response = app
        .oneshot(unknown_request)
        .await
        .expect("unknown path response");
    let unknown_status = unknown_response.status();
    let unknown_body = to_bytes(unknown_response.into_body(), 4096)
        .await
        .expect("unknown path body");

    // Assert
    assert_eq!(method_status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        serde_json::from_slice::<Value>(&method_body).expect("method error")["code"],
        "METHOD_NOT_ALLOWED"
    );
    assert_eq!(unknown_status, StatusCode::NOT_FOUND);
    assert_eq!(
        serde_json::from_slice::<Value>(&unknown_body).expect("endpoint error")["code"],
        "ENDPOINT_NOT_FOUND"
    );
    assert_eq!(source.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn non_loopback_listener_requires_bearer_authentication() {
    // Arrange
    let source = Arc::new(TestSource {
        duplicate: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        envelopes: AsyncMutex::new(Vec::new()),
    });
    let config = HttpIngressConfig {
        listener: "0.0.0.0:8080".parse().expect("address"),
        routes: vec![route(None)],
        global_concurrency: 16,
        max_connections: MAX_INGRESS_CONNECTIONS,
    };

    // Act
    let result = HttpIngressAdapter::new(
        config,
        source,
        Arc::new(TestBindings {
            active: AtomicBool::new(true),
        }),
        &TestSecretResolver,
    );

    // Assert
    assert_eq!(
        result.err().expect("missing authentication profile"),
        AdapterConfigError::AuthenticationRequired
    );
}

#[test]
fn configuration_bounds_routes_networks_and_secret_handles() {
    // Arrange
    let routes = vec![route(None); MAX_ROUTES + 1];
    let route_overflow =
        HttpIngressConfig::loopback("127.0.0.1:0".parse().expect("address"), routes);
    let mut connection_overflow =
        HttpIngressConfig::loopback("127.0.0.1:0".parse().expect("address"), vec![route(None)]);
    connection_overflow.max_connections = MAX_ALLOWED_INGRESS_CONNECTIONS + 1;
    let mut network_overflow = route(None);
    network_overflow.allowed_remote_ips = (0..=MAX_ALLOWED_REMOTE_IPS)
        .map(|index| IpAddr::V4(Ipv4Addr::new(198, 51, 100, index as u8)))
        .collect();
    let now = Utc::now();
    let handle_overflow = route(Some(BearerProfile {
        current: SecretWindow {
            secret_handle: "h".repeat(MAX_SECRET_HANDLE_BYTES + 1),
            not_before: now - ChronoDuration::minutes(1),
            not_after: now + ChronoDuration::minutes(5),
        },
        next: None,
    }));

    // Act
    let route_result = HttpIngressAdapter::new(
        route_overflow,
        Arc::new(TestSource {
            duplicate: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            envelopes: AsyncMutex::new(Vec::new()),
        }),
        Arc::new(TestBindings {
            active: AtomicBool::new(true),
        }),
        &TestSecretResolver,
    );
    let network_result = RouteState::compile(
        network_overflow,
        IngressProfile::CloudEvents,
        &TestSecretResolver,
    );
    let connection_result = HttpIngressAdapter::new(
        connection_overflow,
        Arc::new(TestSource {
            duplicate: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            envelopes: AsyncMutex::new(Vec::new()),
        }),
        Arc::new(TestBindings {
            active: AtomicBool::new(true),
        }),
        &TestSecretResolver,
    );
    let handle_result = RouteState::compile(
        handle_overflow,
        IngressProfile::CloudEvents,
        &TestSecretResolver,
    );

    // Assert
    assert_eq!(route_result.err(), Some(AdapterConfigError::Invalid));
    assert_eq!(connection_result.err(), Some(AdapterConfigError::Invalid));
    assert_eq!(network_result.err(), Some(AdapterConfigError::Invalid));
    assert_eq!(handle_result.err(), Some(AdapterConfigError::Invalid));
}

#[test]
fn duplicate_binding_routes_cannot_multiply_the_binding_quota() {
    // Arrange
    let first = route(None);
    let mut second = first.clone();
    second.path = "/events/other".into();
    let config =
        HttpIngressConfig::loopback("127.0.0.1:0".parse().expect("address"), vec![first, second]);

    // Act
    let result = HttpIngressAdapter::new(
        config,
        Arc::new(TestSource {
            duplicate: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            envelopes: AsyncMutex::new(Vec::new()),
        }),
        Arc::new(TestBindings {
            active: AtomicBool::new(true),
        }),
        &TestSecretResolver,
    );

    // Assert
    assert_eq!(result.err(), Some(AdapterConfigError::Invalid));
}

#[test]
fn request_deadline_has_the_documented_one_millisecond_lower_bound() {
    // Arrange
    let mut route = route(None);
    route.limits.request_deadline = Duration::from_nanos(1);

    // Act
    let below_minimum = route.validate(MAX_BODY_BYTES);
    route.limits.request_deadline = Duration::from_millis(1);
    let at_minimum = route.validate(MAX_BODY_BYTES);

    // Assert
    assert_eq!(below_minimum, Err(AdapterConfigError::Invalid));
    assert_eq!(at_minimum, Ok(()));
}

#[test]
fn remote_peer_requires_an_exact_network_allowlist_entry() {
    // Arrange
    let route = route(None);
    let route = RouteState::compile(route, IngressProfile::CloudEvents, &TestSecretResolver)
        .expect("route");

    // Act
    let allowed = route.permits_peer(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let denied = route.permits_peer(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10)));

    // Assert
    assert!(allowed);
    assert!(!denied);
}
