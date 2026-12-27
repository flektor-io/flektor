use crate::provider_http::connector::config::PaginationConfig;
use crate::provider_http::provider::auth::resolve_handle;
use crate::provider_http::provider::{
    DestinationLimit, HttpProvider, bounded_artifact_stream,
    contract::{HttpInfrastructure, HttpInvocationContext, HttpRequest},
    is_cookie_value_byte, is_http_token_byte, pagination_items, pagination_next_url,
    parse_content_range,
    transport::{decode_body, retry_after_error, scalar_query_value},
};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
use flektor_contracts::PinnedAddresses;
use flektor_contracts::ports::{
    EgressAuthorizer, EgressError, EgressPolicy, EgressRequest, EgressResolver,
    PINNED_ADDRESSES_METADATA_KEY, PolicyEgressAuthorizer,
};
use flektor_hosting_testkit::{FaultBehavior, FaultyHttpServer};
use flektor_plugin_sdk::{
    ArtifactReadStream, CAPABILITY_PROVIDER_FAILED, CAPABILITY_UNAUTHORIZED,
    CapabilityInvocationContext, CapabilityInvocationRequest, CapabilityInvoker,
    CapabilityRequirement, ConnectorErrorKind, HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY,
    OperatorError, PayloadRef, SecretHandleResolver, StreamingArtifactStore, UploadSession,
    sha256_hex,
};
use flektor_plugin_sdk::{
    CAPABILITY_INVALID, CAPABILITY_MISSING, CAPABILITY_REQUEST_SCHEMA_DIGEST,
    CAPABILITY_RESPONSE_SCHEMA_DIGEST, CAPABILITY_SCHEMA_INCOMPATIBLE,
};
use futures::StreamExt;
use futures::stream::iter as StreamIter;
use metrics::{
    Counter, CounterFn, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit,
};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::future::pending;
use std::io::ErrorKind;
use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::task::{JoinHandle as TaskJoinHandle, yield_now};
use tokio::time::advance;
use tokio::time::timeout as TimeTimeout;

type SequenceResponse = (String, Vec<(String, String)>, Vec<u8>);
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::spawn;
use url::Url;

#[derive(Default)]
struct HttpMetricCapture(Mutex<Vec<(String, String, Arc<AtomicUsize>)>>);

struct HttpMetricCount(Arc<AtomicUsize>);

impl CounterFn for HttpMetricCount {
    fn increment(&self, value: u64) {
        self.0.fetch_add(value as usize, Ordering::Relaxed);
    }

    fn absolute(&self, value: u64) {
        self.0.fetch_max(value as usize, Ordering::Relaxed);
    }
}

impl HistogramFn for HttpMetricCount {
    fn record(&self, _value: f64) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl HttpMetricCapture {
    fn register(&self, key: &Key) -> Option<Arc<HttpMetricCount>> {
        if !matches!(
            key.name(),
            "flektor_http_requests_total" | "flektor_http_request_duration_seconds"
        ) {
            return None;
        }
        let count = Arc::new(AtomicUsize::new(0));
        let status = key
            .labels()
            .find(|label| label.key() == "status_class")
            .expect("status class")
            .value()
            .to_owned();
        self.0
            .lock()
            .expect("capture")
            .push((key.name().to_owned(), status, Arc::clone(&count)));
        Some(Arc::new(HttpMetricCount(count)))
    }
}

impl Recorder for HttpMetricCapture {
    fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}
    fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}
    fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        self.register(key)
            .map(Counter::from_arc)
            .unwrap_or_else(Counter::noop)
    }

    fn register_gauge(&self, _key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }

    fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        self.register(key)
            .map(Histogram::from_arc)
            .unwrap_or_else(Histogram::noop)
    }
}

struct Secrets;

struct TlsSecrets;

#[derive(Default)]
struct MemoryArtifactStore {
    uploads: Mutex<BTreeMap<String, Vec<u8>>>,
    sequence: AtomicUsize,
}

impl MemoryArtifactStore {
    fn seed(&self, reference: &str, bytes: &[u8]) -> PayloadRef {
        self.uploads
            .lock()
            .expect("artifact uploads")
            .insert(reference.into(), bytes.to_vec());
        PayloadRef::Artifact {
            reference: reference.into(),
            digest: format!("sha256:{}", sha256_hex(bytes)),
            size_bytes: bytes.len() as u64,
            media_type: Some("application/octet-stream".into()),
        }
    }

    fn bytes(&self, reference: &str) -> Vec<u8> {
        self.uploads
            .lock()
            .expect("artifact uploads")
            .get(reference)
            .cloned()
            .expect("stored artifact")
    }
}

#[async_trait]
impl StreamingArtifactStore for MemoryArtifactStore {
    async fn begin_upload(
        &self,
        media_type: Option<String>,
        size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        let id = format!(
            "http-artifact-{}",
            self.sequence.fetch_add(1, Ordering::Relaxed)
        );
        self.uploads
            .lock()
            .expect("artifact uploads")
            .insert(id.clone(), Vec::new());
        Ok(UploadSession {
            id,
            media_type,
            size_hint,
            offset_bytes: 0,
            resume_token: None,
        })
    }

    async fn write_part(&self, session: &UploadSession, chunk: &[u8]) -> Result<(), OperatorError> {
        let mut uploads = self.uploads.lock().expect("artifact uploads");
        uploads
            .get_mut(&session.id)
            .ok_or_else(|| OperatorError::invalid("artifact upload is unavailable"))?
            .extend_from_slice(chunk);
        Ok(())
    }

    async fn finish_upload(
        &self,
        session: &UploadSession,
        expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        let uploads = self.uploads.lock().expect("artifact uploads");
        let bytes = uploads
            .get(&session.id)
            .ok_or_else(|| OperatorError::invalid("artifact upload is unavailable"))?;
        let digest = format!("sha256:{}", sha256_hex(bytes));
        if expected_digest.is_some_and(|expected| expected != digest) {
            return Err(OperatorError::invalid("artifact digest did not match"));
        }
        Ok(PayloadRef::Artifact {
            reference: session.id.clone(),
            digest,
            size_bytes: bytes.len() as u64,
            media_type: session.media_type.clone(),
        })
    }

    async fn abort_upload(&self, session: &UploadSession) -> Result<(), OperatorError> {
        self.uploads
            .lock()
            .expect("artifact uploads")
            .remove(&session.id);
        Ok(())
    }

    async fn open_read(&self, reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        let bytes = self.bytes(reference);
        Ok(Box::pin(StreamIter([Ok(bytes)])))
    }
}

#[derive(Clone)]
struct RebindingResolver {
    address: Arc<Mutex<IpAddr>>,
    calls: Arc<AtomicUsize>,
}

impl RebindingResolver {
    fn new(address: IpAddr) -> Self {
        Self {
            address: Arc::new(Mutex::new(address)),
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn change_address(&self, address: IpAddr) {
        *self.address.lock().expect("resolver lock") = address;
    }
}

#[async_trait]
impl EgressResolver for RebindingResolver {
    async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![*self.address.lock().expect("resolver lock")])
    }
}

fn http_invocation(url: &str, context: CapabilityInvocationContext) -> CapabilityInvocationRequest {
    CapabilityInvocationRequest {
        capability: HTTP_REQUEST_CAPABILITY.into(),
        operation: "request".into(),
        descriptor_digest: String::new(),
        request_schema_digest: String::new(),
        response_schema_digest: String::new(),
        input: json!({"url": url, "method": "GET"}),
        context,
    }
}

fn scoped_invocation(
    capability: &str,
    operation: &str,
    input: Value,
) -> CapabilityInvocationRequest {
    let mut context = CapabilityInvocationContext::default();
    context
        .metadata
        .insert("organizationId".into(), Value::String("test-org".into()));
    CapabilityInvocationRequest {
        capability: capability.into(),
        operation: operation.into(),
        descriptor_digest: String::new(),
        request_schema_digest: String::new(),
        response_schema_digest: String::new(),
        input,
        context,
    }
}

impl SecretHandleResolver for Secrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        Ok(format!("value:{handle}").into_bytes())
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization == "test-org" {
            self.resolve(handle)
        } else {
            Err(OperatorError::capability_unauthorized("secret handle"))
        }
    }
}

impl SecretHandleResolver for TlsSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "client-cert" => Ok(include_bytes!("../../tests/fixtures/client-cert.pem").to_vec()),
            "client-key" => Ok(include_bytes!("../../tests/fixtures/client-key.pem").to_vec()),
            _ => Err(OperatorError::capability_unauthorized("secret handle")),
        }
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization == "test-org" {
            self.resolve(handle)
        } else {
            Err(OperatorError::capability_unauthorized("secret handle"))
        }
    }
}

async fn serve(status_line: &str, body: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let status_line = status_line.to_owned();
    let body = body.to_owned();
    spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buffer = vec![0_u8; 4096];
        let _ = stream.read(&mut buffer).await;
        let response = format!(
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes()).await;
    });
    format!("http://{addr}/")
}

async fn capture_requests(count: usize) -> (String, TaskJoinHandle<Vec<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let server = spawn(async move {
        let mut requests = Vec::with_capacity(count);
        for _ in 0..count {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut request = Vec::new();
            let mut chunk = [0_u8; 4096];
            let mut content_end = None;
            loop {
                let read = stream.read(&mut chunk).await.expect("read request");
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..read]);
                if content_end.is_none()
                    && let Some(header_end) =
                        request.windows(4).position(|window| window == b"\r\n\r\n")
                {
                    let headers = String::from_utf8_lossy(&request[..header_end]);
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    content_end = Some(header_end + 4 + content_length);
                }
                if content_end.is_some_and(|end| request.len() >= end) {
                    break;
                }
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .await
                .expect("write response");
            requests.push(request);
        }
        requests
    });
    (format!("http://{address}/"), server)
}

async fn serve_sequence(
    responses: Vec<SequenceResponse>,
) -> (String, TaskJoinHandle<Vec<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let server = spawn(async move {
        let mut requests = Vec::with_capacity(responses.len());
        for (status, headers, body) in responses {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut request = Vec::new();
            let mut chunk = [0_u8; 4096];
            let mut request_end = None;
            loop {
                let read = stream.read(&mut chunk).await.expect("read request");
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..read]);
                if request_end.is_none()
                    && let Some(header_end) =
                        request.windows(4).position(|window| window == b"\r\n\r\n")
                {
                    let headers = String::from_utf8_lossy(&request[..header_end]);
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    request_end = Some(header_end + 4 + content_length);
                }
                if request_end.is_some_and(|end| request.len() >= end) {
                    break;
                }
            }
            let mut response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                body.len()
            );
            for (name, value) in headers {
                response.push_str(&format!(
                    "{name}: {}\r\n",
                    value.replace("{port}", &address.port().to_string())
                ));
            }
            response.push_str("\r\n");
            stream
                .write_all(response.as_bytes())
                .await
                .expect("write response headers");
            stream.write_all(&body).await.expect("write response body");
            requests.push(request);
        }
        requests
    });
    (format!("http://{address}/items"), server)
}

#[tokio::test]
async fn missing_capability_is_distinct_from_unauthorized() {
    // Arrange
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let missing = provider
        .invoke(
            HTTP_GRAPHQL_CAPABILITY,
            json!({"endpoint": "https://example.invalid", "operationType": "query"}),
        )
        .await
        .expect_err("missing");
    let unknown = provider
        .invoke("flektor.custom.action.v1", json!({}))
        .await
        .expect_err("unknown");

    // Assert
    assert_eq!(missing.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(unknown.code, CAPABILITY_MISSING);
}

#[test]
fn descriptor_exposes_selected_capability_digests_and_limits() {
    let provider =
        HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY]).expect("provider");

    let descriptor = provider.descriptor().expect("descriptor");

    assert_eq!(descriptor.provider.id, "flektor-provider-http");
    assert_eq!(descriptor.connector_package_id, "flektor-http");
    assert_eq!(descriptor.capability_names.len(), 2);
    assert_eq!(descriptor.supported_limits.max_payload_bytes, 16_777_216);
    assert!(
        descriptor
            .capability_descriptor_digests
            .contains_key(HTTP_REQUEST_CAPABILITY)
    );
}

#[tokio::test]
async fn typed_http_port_rejects_hermetic_egress() {
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");
    let request = HttpRequest::from_value(json!({
        "url": "https://example.invalid",
        "method": "GET"
    }))
    .expect("request");

    let error = <HttpProvider as HttpInfrastructure>::request(
        &provider,
        HttpInvocationContext {
            deadline_unix_ms: None,
            hermetic: true,
        },
        request,
    )
    .await
    .expect_err("hermetic request");

    assert_eq!(error.code, "FLEKTOR.EGRESS.DENIED");
}

#[tokio::test]
async fn schema_mismatch_is_rejected_before_io() {
    // Arrange
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");
    let requirement = CapabilityRequirement::new(
        HTTP_REQUEST_CAPABILITY,
        CAPABILITY_REQUEST_SCHEMA_DIGEST,
        CAPABILITY_RESPONSE_SCHEMA_DIGEST,
    );

    // Act
    let error = provider
        .invoke_required(
            &requirement,
            json!({"url": "https://example.invalid", "method": "GET"}),
        )
        .await
        .expect_err("schema");

    // Assert
    assert_eq!(error.code, CAPABILITY_SCHEMA_INCOMPATIBLE);
}

#[tokio::test]
async fn pinned_client_connects_only_to_the_validated_address() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let server = spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut request = [0_u8; 1024];
        let _ = stream.read(&mut request).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await
            .expect("response");
    });
    let mut pins = Map::new();
    pins.insert(
        format!("pinned.test:{}", address.port()),
        json!([address.ip().to_string()]),
    );
    let mut context = CapabilityInvocationContext::default();
    context
        .metadata
        .insert(PINNED_ADDRESSES_METADATA_KEY.into(), Value::Object(pins));
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let output = provider
        .invoke_with_context(http_invocation(
            &format!("http://pinned.test:{}/", address.port()),
            context,
        ))
        .await
        .expect("pinned request");
    server.await.expect("server");

    // Assert
    assert_eq!(output["statusCode"], 200);
    assert_eq!(output["body"], "ok");
}

#[tokio::test]
async fn rebinding_resolver_cannot_redirect_the_connection_after_authorization() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let server = spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut request = [0_u8; 1024];
        let _ = stream.read(&mut request).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await
            .expect("response");
    });
    let url = Url::parse(&format!("http://rebinding.test:{}/", address.port())).expect("url");
    let resolver = RebindingResolver::new(address.ip());
    let authorizer = PolicyEgressAuthorizer::new(
        EgressPolicy {
            allow_private_networks: true,
            ..Default::default()
        },
        resolver.clone(),
    );
    let authorized = authorizer
        .authorize(EgressRequest::new(url.clone(), "GET"))
        .await
        .expect("authorized URL");
    let mut pinned = PinnedAddresses::default();
    pinned.insert(&authorized).expect("pin");
    resolver.change_address("127.0.0.2".parse().expect("rebound address"));
    let context = CapabilityInvocationContext {
        metadata: BTreeMap::from([(PINNED_ADDRESSES_METADATA_KEY.into(), pinned.to_metadata())]),
        ..Default::default()
    };
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let output = provider
        .invoke_with_context(http_invocation(url.as_str(), context))
        .await
        .expect("connection uses the authorized address");
    server.await.expect("server");

    // Assert
    assert_eq!(output["body"], "ok");
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn missing_pin_for_dns_name_fails_closed_without_connecting() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("address").port();
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let error = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": format!("http://missing-pin.test:{port}/"), "method": "GET"}),
        )
        .await
        .expect_err("missing pin");
    let listener = listener.into_std().expect("standard listener");
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    let connection = listener.accept().expect_err("must not connect");

    // Assert
    assert_eq!(error.code, "FLEKTOR.EGRESS.PIN_MISSING");
    assert_eq!(connection.kind(), ErrorKind::WouldBlock);
}

#[tokio::test]
async fn ip_literal_destination_does_not_require_a_pin() {
    // Arrange
    let url = serve("200 OK", "{\"ok\":true}").await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let output = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": url, "method": "GET"}),
        )
        .await
        .expect("http");

    // Assert
    assert_eq!(output["statusCode"], 200);
    assert_eq!(output["body"]["ok"], true);
}

#[tokio::test]
async fn response_limit_is_enforced_before_returning_body() {
    // Arrange
    let url = serve("200 OK", "0123456789").await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let error = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "GET",
                "response": {"maxBytes": 4, "artifactThresholdBytes": 4}
            }),
        )
        .await
        .expect_err("response limit");

    // Assert
    assert_eq!(error.code, "FLEKTOR.HTTP.RESPONSE_TOO_LARGE");
}

#[tokio::test]
async fn unsupported_redirect_and_tls_bypass_options_fail_closed() {
    // Arrange
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let redirects = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": "https://example.invalid",
                "followRedirects": true
            }),
        )
        .await
        .expect_err("redirect policy");
    let tls = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": "https://example.invalid",
                "insecureSkipTlsVerify": true
            }),
        )
        .await
        .expect_err("tls policy");

    // Assert
    assert_eq!(redirects.code, "FLEKTOR.EGRESS.UNAVAILABLE");
    assert_eq!(tls.code, "FLEKTOR.HTTP.TLS_POLICY");
}

#[tokio::test]
async fn request_deadline_maps_to_provider_failure() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    spawn(async move {
        let _ = listener.accept().await;
        pending::<()>().await;
    });
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let error = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": format!("http://{addr}/"), "method": "GET", "timeoutMs": 50}),
        )
        .await
        .expect_err("deadline");

    // Assert
    assert_eq!(error.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(error.retryable());
}

#[tokio::test]
async fn request_metrics_count_timeout_transport_error_and_unavailable() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let timeout_address = listener.local_addr().expect("address");
    let server = spawn(async move {
        let (_stream, _) = listener.accept().await.expect("accept");
        pending::<()>().await;
    });
    let refused = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let refused_address = refused.local_addr().expect("address");
    drop(refused);
    let unavailable = serve("503 Service Unavailable", "{}").await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");
    let capture = HttpMetricCapture::default();
    let guard = metrics::set_default_local_recorder(&capture);

    for (url, timeout_ms, expected_code) in [
        (
            format!("http://{timeout_address}/"),
            50,
            "FLEKTOR.HTTP.TRANSPORT",
        ),
        (
            format!("http://{refused_address}/"),
            5_000,
            "FLEKTOR.HTTP.TRANSPORT",
        ),
        (unavailable, 5_000, "FLEKTOR.HTTP.SERVICE_UNAVAILABLE"),
    ] {
        let error = provider
            .invoke(
                HTTP_REQUEST_CAPABILITY,
                json!({"url": url, "method": "GET", "timeoutMs": timeout_ms}),
            )
            .await
            .expect_err("request must fail");
        assert_eq!(error.code, expected_code);
        if expected_code == "FLEKTOR.HTTP.TRANSPORT" {
            assert_eq!(
                error.kind,
                if url.contains(&timeout_address.to_string()) {
                    ConnectorErrorKind::Timeout
                } else {
                    ConnectorErrorKind::Transient
                }
            );
        }
    }
    drop(guard);
    server.abort();
    let records = capture.0.lock().expect("capture");
    for status in ["timeout", "error", "5xx"] {
        for name in [
            "flektor_http_requests_total",
            "flektor_http_request_duration_seconds",
        ] {
            assert_eq!(
                records
                    .iter()
                    .filter(|(metric, class, _)| metric == name && class == status)
                    .map(|(_, _, count)| count.load(Ordering::Relaxed))
                    .sum::<usize>(),
                1,
                "{name} {status}: {records:?}"
            );
        }
    }
}

#[tokio::test]
async fn graphql_posts_to_the_endpoint() {
    // Arrange
    let url = serve("200 OK", "{\"data\":{\"ping\":\"pong\"}}").await;
    let provider = HttpProvider::new([HTTP_GRAPHQL_CAPABILITY]).expect("provider");

    // Act
    let output = provider
        .invoke(
            HTTP_GRAPHQL_CAPABILITY,
            json!({
                "endpoint": url,
                "operationType": "query",
                "document": "query { ping }"
            }),
        )
        .await
        .expect("graphql");

    // Assert
    assert_eq!(output["data"]["ping"], "pong");
}

#[tokio::test]
async fn provider_failures_use_a_distinct_code() {
    // Arrange
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let error = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": "http://127.0.0.1:1/", "method": "GET", "timeoutMs": 50}),
        )
        .await
        .expect_err("failed");

    // Assert
    assert_eq!(error.code, "FLEKTOR.HTTP.TRANSPORT");
}

#[test]
fn response_decoding_preserves_bytes_and_rejects_implicit_binary() {
    let implicit = decode_body(&[0xff, 0x00], None, None).expect_err("binary response");
    let bytes = decode_body(&[0xff, 0x00], Some("bytes"), None).expect("base64 bytes");
    let latin1 = decode_body(
        b"caf\xe9",
        Some("text"),
        Some("text/plain; charset=iso-8859-1"),
    )
    .expect("charset-aware text");
    let invalid_json = decode_body(b"not-json", Some("json"), None).expect_err("strict JSON");

    assert_eq!(
        implicit.code,
        "FLEKTOR.HTTP.BINARY_RESPONSE_REQUIRES_EXPLICIT_DECODING"
    );
    assert_eq!(bytes, json!("/wA="));
    assert_eq!(latin1, json!("café"));
    assert_eq!(invalid_json.code, "FLEKTOR.HTTP.RESPONSE_JSON_INVALID");
}

#[test]
fn pagination_items_requires_the_configured_json_pointer() {
    let response = json!({"results": [{"id": 1}]});

    assert_eq!(
        pagination_items(&response, Some("/results")).expect("items"),
        &[json!({"id": 1})]
    );
    let missing = pagination_items(&response, Some("/items")).expect_err("missing path");
    assert_eq!(missing.code, "FLEKTOR.HTTP.PAGINATION_ITEMS_INVALID");
}

#[test]
fn pagination_strategies_build_next_urls() {
    let current = Url::parse("https://example.invalid/items?page=1&offset=10").expect("URL");
    let empty_headers = BTreeMap::new();

    let cursor = PaginationConfig {
        strategy: "cursor".into(),
        next_pointer: Some("/nextCursor".into()),
        cursor_parameter: Some("after".into()),
        ..PaginationConfig::default()
    };
    let next = pagination_next_url(
        &cursor,
        &empty_headers,
        &json!({"nextCursor": "a+b"}),
        &current,
        1,
        2,
    )
    .expect("cursor")
    .expect("next cursor");
    assert_eq!(
        next.query_pairs()
            .find(|(key, _)| key == "after")
            .expect("cursor query")
            .1,
        "a+b"
    );

    let page = PaginationConfig {
        strategy: "page_number".into(),
        page_size: Some(2),
        ..PaginationConfig::default()
    };
    let next = pagination_next_url(&page, &empty_headers, &Value::Null, &current, 1, 2)
        .expect("page number")
        .expect("next page");
    assert_eq!(
        next.query_pairs()
            .find(|(key, _)| key == "page")
            .expect("page query")
            .1,
        "2"
    );

    let offset = PaginationConfig {
        strategy: "offset".into(),
        page_size: Some(2),
        ..PaginationConfig::default()
    };
    let next = pagination_next_url(&offset, &empty_headers, &Value::Null, &current, 1, 2)
        .expect("offset")
        .expect("next offset");
    assert_eq!(
        next.query_pairs()
            .find(|(key, _)| key == "offset")
            .expect("offset query")
            .1,
        "12"
    );

    let link = PaginationConfig {
        strategy: "link_header".into(),
        ..PaginationConfig::default()
    };
    let headers = BTreeMap::from([("link".into(), vec!["<next?page=2>; rel=\"next\"".into()])]);
    let next = pagination_next_url(&link, &headers, &Value::Null, &current, 1, 2)
        .expect("link")
        .expect("next link");
    assert_eq!(next.as_str(), "https://example.invalid/next?page=2");

    let body_url = PaginationConfig {
        strategy: "next_url_in_body".into(),
        next_pointer: Some("/next".into()),
        ..PaginationConfig::default()
    };
    let next = pagination_next_url(
        &body_url,
        &empty_headers,
        &json!({"next": "?cursor=next"}),
        &current,
        1,
        2,
    )
    .expect("next URL")
    .expect("body next URL");
    assert_eq!(next.as_str(), "https://example.invalid/items?cursor=next");
}

#[test]
fn content_range_requires_a_valid_contiguous_range() {
    let valid = parse_content_range("bytes 10-19/100").expect("valid range");
    assert_eq!((valid.start, valid.end), (10, 19));
    assert!(parse_content_range("bytes 10-19/*").is_some());
    assert!(parse_content_range("bytes 19-10/100").is_none());
    assert!(parse_content_range("bytes 10-100/100").is_none());
    assert!(parse_content_range("bytes 10-19").is_none());
}

#[test]
fn cookie_grammar_rejects_invalid_names_and_values() {
    assert!(is_http_token_byte(b'a'));
    assert!(is_http_token_byte(b'.'));
    assert!(!is_http_token_byte(b' '));
    assert!(is_cookie_value_byte(b'='));
    assert!(!is_cookie_value_byte(b' '));
    assert!(!is_cookie_value_byte(b';'));
    assert!(!is_cookie_value_byte(b'\"'));
}

#[tokio::test]
async fn artifact_request_stream_enforces_declared_size_without_buffering() {
    let stream: ArtifactReadStream = Box::pin(StreamIter([Ok(vec![1, 2]), Ok(vec![3])]));
    let chunks = bounded_artifact_stream(stream, 3)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|chunk| chunk.expect("chunk"))
        .collect::<Vec<_>>();
    assert_eq!(
        chunks,
        vec![
            bytes::Bytes::from_static(&[1, 2]),
            bytes::Bytes::from_static(&[3])
        ]
    );

    let too_long: ArtifactReadStream = Box::pin(StreamIter([Ok(vec![1, 2, 3, 4])]));
    assert!(
        bounded_artifact_stream(too_long, 3)
            .collect::<Vec<_>>()
            .await
            .iter()
            .any(Result::is_err)
    );

    let too_short: ArtifactReadStream = Box::pin(StreamIter([Ok(vec![1, 2])]));
    assert!(
        bounded_artifact_stream(too_short, 3)
            .collect::<Vec<_>>()
            .await
            .iter()
            .any(Result::is_err)
    );
}

#[test]
fn query_scalars_and_retry_after_hints_are_stable() {
    assert_eq!(scalar_query_value(&json!(true)).as_deref(), Some("true"));
    assert_eq!(scalar_query_value(&json!(42)).as_deref(), Some("42"));
    assert_eq!(scalar_query_value(&Value::Null).as_deref(), Some("null"));
    assert_eq!(scalar_query_value(&json!({"nested": 1})), None);

    let limited = retry_after_error(429, Some("2")).expect("retry hint");
    assert_eq!(limited.code, "FLEKTOR.HTTP.RATE_LIMITED");
    assert_eq!(limited.retry_after_seconds, Some(2));
    assert_eq!(limited.details.get("retryAfterMs"), Some(&json!(2_000)));
    assert!(retry_after_error(200, Some("2")).is_none());
}

#[tokio::test]
async fn retry_after_statuses_return_typed_delays_from_http_responses() {
    let (base_url, server) = serve_sequence(vec![
        (
            "429 Too Many Requests".into(),
            vec![("Retry-After".into(), "2".into())],
            br#"{"error":"limited"}"#.to_vec(),
        ),
        (
            "503 Service Unavailable".into(),
            vec![("Retry-After".into(), "1".into())],
            br#"{"error":"unavailable"}"#.to_vec(),
        ),
    ])
    .await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");
    let mut limited_url = Url::parse(&base_url).expect("rate-limit URL");
    limited_url.set_path("/limited");
    let mut unavailable_url = Url::parse(&base_url).expect("service URL");
    unavailable_url.set_path("/unavailable");

    let limited = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": limited_url.as_str(), "method": "GET"}),
        )
        .await
        .expect_err("429 status");
    let unavailable = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": unavailable_url.as_str(), "method": "GET"}),
        )
        .await
        .expect_err("503 status");
    let _ = server.await.expect("captured retry responses");

    assert_eq!(limited.code, "FLEKTOR.HTTP.RATE_LIMITED");
    assert_eq!(limited.retry_after_seconds, Some(2));
    assert_eq!(limited.details.get("retryAfterMs"), Some(&json!(2_000)));
    assert_eq!(unavailable.code, "FLEKTOR.HTTP.SERVICE_UNAVAILABLE");
    assert_eq!(unavailable.retry_after_seconds, Some(1));
    assert_eq!(unavailable.details.get("retryAfterMs"), Some(&json!(1_000)));
}

#[tokio::test]
async fn request_encodings_apply_query_cookies_and_enforce_wire_size() {
    let (url, server) = capture_requests(3).await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");
    provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "POST",
                "query": {"enabled": true, "n": 7, "tag": ["a", "b"]},
                "cookies": {"sid": "cookie-value"},
                "bodyEncoding": "form",
                "body": {"name": "Ada", "tag": ["one", "two"]}
            }),
        )
        .await
        .expect("form request");
    provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "POST",
                "bodyEncoding": "multipart",
                "body": {"name": "Ada", "tag": ["one", "two"]}
            }),
        )
        .await
        .expect("multipart request");
    provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "POST",
                "bodyEncoding": "base64",
                "maxRequestBytes": 3,
                "body": "AQID"
            }),
        )
        .await
        .expect("base64 request");
    let oversized = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "POST",
                "bodyEncoding": "multipart",
                "maxRequestBytes": 10,
                "body": {"x": "y"}
            }),
        )
        .await
        .expect_err("multipart framing exceeds the wire limit");
    let requests = server.await.expect("captured requests");
    let form = String::from_utf8_lossy(&requests[0]).to_ascii_lowercase();
    let multipart = String::from_utf8_lossy(&requests[1]).to_ascii_lowercase();
    let base64 = &requests[2];

    assert!(form.contains("enabled=true"));
    assert!(form.contains("n=7"));
    assert!(form.contains("tag=a&tag=b"));
    assert!(form.contains("cookie: sid=cookie-value"));
    assert!(form.contains("name=ada&tag=one&tag=two"));
    assert!(multipart.contains("content-type: multipart/form-data; boundary="));
    assert!(multipart.contains("name=\"name\""));
    assert!(multipart.contains("name=\"tag\""));
    assert!(
        String::from_utf8_lossy(base64)
            .to_ascii_lowercase()
            .contains("content-type: application/octet-stream")
    );
    assert!(base64.ends_with(&[1, 2, 3]));
    assert_eq!(oversized.code, "FLEKTOR.HTTP.REQUEST_TOO_LARGE");
}

#[tokio::test]
async fn multipart_streams_artifact_parts_from_the_artifact_store() {
    let (url, server) = capture_requests(1).await;
    let store = Arc::new(MemoryArtifactStore::default());
    let artifact = store.seed("multipart-source", b"streamed-artifact-bytes");
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_streaming_artifacts(store);
    provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "POST",
                "bodyEncoding": "multipart",
                "maxRequestBytes": 4096,
                "body": {"upload": serde_json::to_value(artifact).expect("artifact reference")}
            }),
        )
        .await
        .expect("multipart artifact request");
    let requests = server.await.expect("captured request");
    let request = String::from_utf8_lossy(&requests[0]).to_ascii_lowercase();

    assert!(request.contains("filename=\"artifact\""));
    assert!(request.contains("streamed-artifact-bytes"));
}

#[tokio::test]
async fn secret_backed_auth_modes_apply_without_exposing_signing_secrets() {
    let (url, server) = capture_requests(6).await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_secrets(Arc::new(Secrets));
    let auth_modes = [
        json!({"type": "bearer", "bearerToken": "@secret.token"}),
        json!({"type": "basic", "username": "@secret.user", "password": "@secret.password"}),
        json!({"type": "api_key", "placement": "header", "name": "x-api-key", "apiKey": "@secret.header-key"}),
        json!({"type": "api_key", "placement": "query", "name": "api.key", "apiKey": "@secret.query-key"}),
        json!({"type": "hmac", "secretKey": "@secret.hmac-key", "algorithm": "sha256", "signatureHeader": "x-signature", "canonicalTemplate": "{method}\n{path}\n{body_sha256}"}),
        json!({"type": "aws_sigv4", "accessKeyId": "@secret.access", "secretAccessKey": "@secret.signing-key", "region": "us-east-1", "service": "execute-api"}),
    ];
    for (index, auth) in auth_modes.into_iter().enumerate() {
        let input = json!({"url": url, "method": "GET", "auth": auth});
        let result = provider
            .invoke_with_context(scoped_invocation(HTTP_REQUEST_CAPABILITY, "request", input))
            .await;
        assert!(
            result.is_ok(),
            "authentication mode {index} failed: {}",
            result
                .err()
                .map_or_else(|| "unknown".into(), |error| error.code)
        );
    }
    let requests = server.await.expect("captured requests");
    let raw_request_text = requests
        .iter()
        .map(|request| String::from_utf8_lossy(request).into_owned())
        .collect::<Vec<_>>();
    let request_text = raw_request_text
        .iter()
        .map(|request| request.to_ascii_lowercase())
        .collect::<Vec<_>>();
    let basic_header = raw_request_text[1]
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("authorization")
                .then(|| value.trim().strip_prefix("Basic "))
                .flatten()
        })
        .expect("basic auth header");
    let basic_credentials = EngineGeneralPurposeSTANDARD
        .decode(basic_header.trim())
        .expect("base64 credentials");

    assert!(request_text[0].contains("authorization: bearer value:token"));
    assert_eq!(basic_credentials, b"value:user:value:password");
    assert!(request_text[2].contains("x-api-key: value:header-key"));
    assert!(request_text[3].contains("api.key=value%3aquery-key"));
    assert!(request_text[4].contains("x-signature:"));
    assert!(!request_text[4].contains("value:hmac-key"));
    assert!(request_text[5].contains("authorization: aws4-hmac-sha256 credential=value:access/"));
    assert!(!request_text[5].contains("value:signing-key"));
}

#[tokio::test]
async fn mtls_identity_is_loaded_from_organization_scoped_secret_handles() {
    let (url, server) = capture_requests(1).await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_secrets(Arc::new(TlsSecrets));
    let output = provider
        .invoke_with_context(scoped_invocation(
            HTTP_REQUEST_CAPABILITY,
            "request",
            json!({
                "url": url,
                "method": "GET",
                "auth": {
                    "type": "mtls",
                    "certificate": "@secret.client-cert",
                    "privateKey": "@secret.client-key"
                }
            }),
        ))
        .await
        .expect("mTLS identity client request");
    let requests = server.await.expect("captured request");
    let request = String::from_utf8_lossy(&requests[0]);

    assert_eq!(output["statusCode"], 200);
    assert!(!request.contains("BEGIN CERTIFICATE"));
    assert!(!request.contains("BEGIN PRIVATE KEY"));
}

#[tokio::test]
async fn jwt_bearer_grant_posts_the_assertion_and_client_id() {
    let (base_url, server) = serve_sequence(vec![
        (
            "200 OK".into(),
            Vec::new(),
            br#"{"access_token":"jwt-access-token"}"#.to_vec(),
        ),
        ("200 OK".into(), Vec::new(), br#"{"ok":true}"#.to_vec()),
    ])
    .await;
    let mut token_url = Url::parse(&base_url).expect("token base URL");
    token_url.set_path("/token");
    let mut endpoint = Url::parse(&base_url).expect("endpoint base URL");
    endpoint.set_path("/protected");
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_secrets(Arc::new(Secrets));
    let output = provider
        .invoke_with_context(scoped_invocation(
            HTTP_REQUEST_CAPABILITY,
            "request",
            json!({
                "url": endpoint.as_str(),
                "method": "GET",
                "auth": {
                    "type": "oauth2",
                    "grantType": "jwt_bearer",
                    "tokenUrl": token_url.as_str(),
                    "clientId": "@secret.client-id",
                    "assertion": "@secret.assertion"
                }
            }),
        ))
        .await
        .expect("JWT bearer request");
    let requests = server.await.expect("captured OAuth requests");
    let token_request = String::from_utf8_lossy(&requests[0]).to_ascii_lowercase();
    let protected_request = String::from_utf8_lossy(&requests[1]).to_ascii_lowercase();
    let token_body = token_request
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .expect("token request body");

    assert_eq!(output["body"]["ok"], true);
    assert!(
        token_body.contains("grant_type=urn%3aietf%3aparams%3aoauth%3agrant-type%3ajwt-bearer")
    );
    assert!(token_body.contains("assertion=value%3aassertion"));
    assert!(token_body.contains("client_id=value%3aclient-id"));
    assert!(!token_body.contains("client_secret"));
    assert!(protected_request.contains("authorization: bearer jwt-access-token"));
}

#[tokio::test]
async fn authorized_redirects_follow_the_hop_and_keep_the_host_policy() {
    let server = FaultyHttpServer::start(vec![
        (
            "/redirect".into(),
            FaultBehavior::Redirect {
                location: "/destination".into(),
            },
        ),
        (
            "/destination".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"followed":true}"#.to_vec(),
            },
        ),
    ])
    .await
    .expect("fault server");
    let authorizer = PolicyEgressAuthorizer::new(
        EgressPolicy {
            allow_private_networks: true,
            ..Default::default()
        },
        RebindingResolver::new("127.0.0.1".parse().expect("loopback")),
    );
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_egress_authorizer(Arc::new(authorizer));

    let output = provider
        .invoke_with_context(scoped_invocation(
            HTTP_REQUEST_CAPABILITY,
            "request",
            json!({
                "url": server.url("/redirect").expect("redirect URL"),
                "method": "GET",
                "followRedirects": true,
                "maxRedirects": 2
            }),
        ))
        .await
        .expect("authorized redirect");
    server.wait_for_requests(2).await;
    let requests = server.requests();

    assert_eq!(output["body"]["followed"], true);
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].path(), "/redirect");
    assert_eq!(requests[1].path(), "/destination");
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn cross_origin_post_redirect_is_authorized_and_strips_credentials() {
    let (base_url, server) = serve_sequence(vec![
        (
            "302 Found".into(),
            vec![(
                "Location".into(),
                "http://destination.test:{port}/destination".into(),
            )],
            Vec::new(),
        ),
        ("200 OK".into(), Vec::new(), br#"{"ok":true}"#.to_vec()),
    ])
    .await;
    let mut source_url = Url::parse(&base_url).expect("source URL");
    source_url
        .set_host(Some("origin.test"))
        .expect("source host");
    source_url.set_path("/start");
    let authorizer = PolicyEgressAuthorizer::new(
        EgressPolicy {
            allow_private_networks: true,
            ..Default::default()
        },
        RebindingResolver::new("127.0.0.1".parse().expect("loopback")),
    );
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_secrets(Arc::new(Secrets))
        .with_egress_authorizer(Arc::new(authorizer));
    let output = provider
        .invoke_with_context(scoped_invocation(
            HTTP_REQUEST_CAPABILITY,
            "request",
            json!({
                "url": source_url.as_str(),
                "method": "POST",
                "body": {"payload": "discarded by 302"},
                "followRedirects": true,
                "maxRedirects": 2,
                "auth": {
                    "type": "bearer",
                    "bearerToken": "@secret.token"
                }
            }),
        ))
        .await
        .expect("authorized cross-origin redirect");
    let requests = server.await.expect("source and destination requests");
    let first = String::from_utf8_lossy(&requests[0]).to_ascii_lowercase();
    let second = String::from_utf8_lossy(&requests[1]).to_ascii_lowercase();

    assert_eq!(output["body"]["ok"], true);
    assert!(first.starts_with("post /start http/1.1"));
    assert!(first.contains("authorization: bearer value:token"));
    assert!(second.starts_with("get /destination http/1.1"));
    assert!(!second.contains("authorization:"));
    assert!(!second.contains("payload"));
}

#[tokio::test]
async fn oauth_token_endpoint_uses_host_egress_authorization() {
    let server = FaultyHttpServer::start(vec![
        (
            "/token".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"access_token":"authorized-token"}"#.to_vec(),
            },
        ),
        (
            "/protected".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"ok":true}"#.to_vec(),
            },
        ),
    ])
    .await
    .expect("fault server");
    let mut token_url =
        Url::parse(&server.url("/token").expect("token URL")).expect("token URL parses");
    token_url.set_host(Some("token.test")).expect("token host");
    let resolver = RebindingResolver::new("127.0.0.1".parse().expect("loopback"));
    let authorizer = PolicyEgressAuthorizer::new(
        EgressPolicy {
            allow_private_networks: true,
            ..Default::default()
        },
        resolver.clone(),
    );
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_secrets(Arc::new(Secrets))
        .with_egress_authorizer(Arc::new(authorizer));

    let output = provider
        .invoke_with_context(scoped_invocation(
            HTTP_REQUEST_CAPABILITY,
            "request",
            json!({
                "url": server.url("/protected").expect("protected URL"),
                "method": "GET",
                "auth": {
                    "type": "oauth2",
                    "grantType": "client_credentials",
                    "tokenUrl": token_url.as_str(),
                    "clientId": "@secret.client-id",
                    "clientSecret": "@secret.client-secret"
                }
            }),
        ))
        .await
        .expect("authorized OAuth request");
    server.wait_for_requests(2).await;

    assert_eq!(output["body"]["ok"], true);
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].path(), "/token");
    assert_eq!(requests[1].path(), "/protected");
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn pagination_rejects_cross_origin_response_urls_before_sending_credentials() {
    for strategy in ["link_header", "next_url_in_body"] {
        let (destination, mut destination_server) = capture_requests(1).await;
        let (headers, body) = if strategy == "link_header" {
            (
                vec![("Link".into(), format!("<{destination}>; rel=\"next\""))],
                json!({"items": [1]}),
            )
        } else {
            (Vec::new(), json!({"items": [1], "next": destination}))
        };
        let (source, source_server) = serve_sequence(vec![(
            "200 OK".into(),
            headers,
            serde_json::to_vec(&body).expect("page JSON"),
        )])
        .await;
        let authorizer = PolicyEgressAuthorizer::new(
            EgressPolicy {
                allow_private_networks: true,
                ..Default::default()
            },
            RebindingResolver::new("127.0.0.1".parse().expect("loopback")),
        );
        let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets))
            .with_egress_authorizer(Arc::new(authorizer));
        let result = provider
            .invoke_with_context(scoped_invocation(
                HTTP_REQUEST_CAPABILITY,
                "request",
                json!({
                    "url": source,
                    "method": "GET",
                    "auth": {"type": "bearer", "bearerToken": "@secret.token"},
                    "pagination": {
                        "strategy": strategy,
                        "itemsPointer": "/items",
                        "nextPointer": "/next",
                        "maxPages": 2,
                        "maxItems": 10,
                        "maxBytes": 1024
                    }
                }),
            ))
            .await;
        let requests = source_server.await.expect("source request");
        assert!(String::from_utf8_lossy(&requests[0]).contains("Bearer value:token"));
        assert!(
            TimeTimeout(Duration::from_millis(100), &mut destination_server)
                .await
                .is_err(),
            "{strategy} sent a request to the different origin"
        );
        destination_server.abort();
        assert_eq!(
            result.expect_err("cross-origin page").code,
            "FLEKTOR.HTTP.PAGINATION_LIMIT"
        );
    }
}

#[tokio::test]
async fn same_origin_pagination_preserves_authentication() {
    let (source, server) = serve_sequence(vec![
        (
            "200 OK".into(),
            vec![("Link".into(), "</next>; rel=\"next\"".into())],
            br#"{"items":[1]}"#.to_vec(),
        ),
        ("200 OK".into(), Vec::new(), br#"{"items":[2]}"#.to_vec()),
    ])
    .await;
    let authorizer = PolicyEgressAuthorizer::new(
        EgressPolicy {
            allow_private_networks: true,
            ..Default::default()
        },
        RebindingResolver::new("127.0.0.1".parse().expect("loopback")),
    );
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_secrets(Arc::new(Secrets))
        .with_egress_authorizer(Arc::new(authorizer));
    let output = provider
        .invoke_with_context(scoped_invocation(
            HTTP_REQUEST_CAPABILITY,
            "request",
            json!({
                "url": source,
                "method": "GET",
                "auth": {"type": "bearer", "bearerToken": "@secret.token"},
                "pagination": {
                    "strategy": "link_header",
                    "itemsPointer": "/items",
                    "maxPages": 2,
                    "maxItems": 10,
                    "maxBytes": 1024
                }
            }),
        ))
        .await
        .expect("same-origin pages");
    let requests = server.await.expect("page requests");
    assert_eq!(output["body"], json!([1, 2]));
    for request in requests {
        assert!(String::from_utf8_lossy(&request).contains("Bearer value:token"));
    }
}

#[tokio::test]
async fn cursor_pagination_aggregates_pages_and_fails_at_item_limits() {
    let (url, server) = serve_sequence(vec![
        (
            "200 OK".into(),
            Vec::new(),
            br#"{"items":[1,2],"cursor":"next"}"#.to_vec(),
        ),
        ("200 OK".into(), Vec::new(), br#"{"items":[3]}"#.to_vec()),
    ])
    .await;
    let authorizer = PolicyEgressAuthorizer::new(
        EgressPolicy {
            allow_private_networks: true,
            ..Default::default()
        },
        RebindingResolver::new("127.0.0.1".parse().expect("loopback")),
    );
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_egress_authorizer(Arc::new(authorizer));
    let output = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "GET",
                "pagination": {
                    "strategy": "cursor",
                    "itemsPointer": "/items",
                    "nextPointer": "/cursor",
                    "cursorParameter": "cursor",
                    "maxPages": 2,
                    "maxItems": 10,
                    "maxBytes": 1024
                }
            }),
        )
        .await
        .expect("two pages");
    let requests = server.await.expect("page requests");
    assert_eq!(output["body"], json!([1, 2, 3]));
    assert!(String::from_utf8_lossy(&requests[1]).contains("cursor=next"));

    let (url, server) = serve_sequence(vec![(
        "200 OK".into(),
        Vec::new(),
        br#"{"items":[1,2,3]}"#.to_vec(),
    )])
    .await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");
    let error = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "GET",
                "pagination": {
                    "strategy": "cursor",
                    "itemsPointer": "/items",
                    "nextPointer": "/cursor",
                    "cursorParameter": "cursor",
                    "maxPages": 1,
                    "maxItems": 2,
                    "maxBytes": 1024
                }
            }),
        )
        .await
        .expect_err("item limit");
    let _ = server.await.expect("limit request");
    assert_eq!(error.code, "FLEKTOR.HTTP.PAGINATION_LIMIT");
}

#[tokio::test]
async fn resumable_download_appends_a_valid_range_and_restarts_on_full_response() {
    let (url, server) = serve_sequence(vec![(
        "206 Partial Content".into(),
        vec![("Content-Range".into(), "bytes 3-5/6".into())],
        b"def".to_vec(),
    )])
    .await;
    let store = Arc::new(MemoryArtifactStore::default());
    let source = store.seed("resume-source", b"abc");
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_streaming_artifacts(store.clone());
    let output = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "GET",
                "response": {
                    "as": "artifact",
                    "maxBytes": 32,
                    "artifactThresholdBytes": 32,
                    "resumeFrom": source,
                    "resumeValidator": "\"etag\""
                }
            }),
        )
        .await
        .expect("valid resumed download");
    let requests = server.await.expect("range request");
    let request = String::from_utf8_lossy(&requests[0]).to_ascii_lowercase();
    let reference = output["body"]["reference"]
        .as_str()
        .expect("artifact reference");

    assert_eq!(store.bytes(reference), b"abcdef");
    assert_eq!(output["body"]["size_bytes"], 6);
    assert!(request.contains("range: bytes=3-"));
    assert!(request.contains("if-range: \"etag\""));
    assert!(request.contains("accept-encoding: identity"));

    let (url, server) =
        serve_sequence(vec![("200 OK".into(), Vec::new(), b"fresh".to_vec())]).await;
    let source = store.seed("restart-source", b"old");
    let output = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "GET",
                "response": {
                    "as": "artifact",
                    "maxBytes": 32,
                    "artifactThresholdBytes": 32,
                    "resumeFrom": source,
                    "resumeValidator": "\"etag\""
                }
            }),
        )
        .await
        .expect("server restarted the full download");
    let _ = server.await.expect("full response request");
    let reference = output["body"]["reference"]
        .as_str()
        .expect("artifact reference");
    assert_eq!(store.bytes(reference), b"fresh");
}

#[tokio::test]
async fn conditional_304_response_keeps_headers_and_has_no_body() {
    let (base_url, server) = serve_sequence(vec![(
        "304 Not Modified".into(),
        vec![("ETag".into(), "\"version-1\"".into())],
        Vec::new(),
    )])
    .await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");
    let mut url = Url::parse(&base_url).expect("conditional URL");
    url.set_path("/cached");
    let output = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url.as_str(),
                "method": "GET",
                "headers": {"If-None-Match": "\"version-1\""},
                "response": {"maxBytes": 16, "artifactThresholdBytes": 16}
            }),
        )
        .await
        .expect("not-modified response");
    let requests = server.await.expect("conditional request");

    assert_eq!(output["statusCode"], 304);
    assert_eq!(output["body"], Value::Null);
    assert_eq!(output["headers"]["etag"][0], "\"version-1\"");
    assert!(
        String::from_utf8_lossy(&requests[0])
            .to_ascii_lowercase()
            .contains("if-none-match: \"version-1\"")
    );
}

#[test]
fn resolved_secret_values_are_rejected() {
    // Arrange
    let secrets = Secrets;

    // Act
    let error = resolve_handle("plaintext", &secrets, Some("test-org")).expect_err("handle");
    let empty = resolve_handle("@secret.", &secrets, Some("test-org")).expect_err("empty");

    // Assert
    assert_eq!(error.code, CAPABILITY_SCHEMA_INCOMPATIBLE);
    assert_eq!(empty.code, CAPABILITY_SCHEMA_INCOMPATIBLE);
}

#[test]
fn secret_bytes_must_be_utf8() {
    // Arrange
    struct Binary;
    impl SecretHandleResolver for Binary {
        fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
            Ok(vec![0xff, 0xfe])
        }

        fn resolve_for_organization(
            &self,
            _organization: &str,
            handle: &str,
        ) -> Result<Vec<u8>, OperatorError> {
            self.resolve(handle)
        }
    }

    // Act
    let error = resolve_handle("@secret.token", &Binary, Some("test-org")).expect_err("utf8");

    // Assert
    assert_eq!(error.code, CAPABILITY_PROVIDER_FAILED);
}

#[tokio::test]
async fn request_rejects_non_objects_invalid_urls_and_methods() {
    // Arrange
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let not_object = provider
        .invoke(HTTP_REQUEST_CAPABILITY, json!("https://example.invalid"))
        .await
        .expect_err("object");
    let invalid_url = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": "not-a-url", "method": "GET"}),
        )
        .await
        .expect_err("url");
    let ftp = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": "ftp://example.invalid/file", "method": "GET"}),
        )
        .await
        .expect_err("ftp");
    let userinfo = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": "https://user:secret@example.invalid", "method": "GET"}),
        )
        .await
        .expect_err("userinfo");
    let method = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({"url": "https://example.invalid", "method": ""}),
        )
        .await
        .expect_err("method");

    // Assert
    assert_eq!(not_object.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(invalid_url.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(ftp.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(userinfo.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(method.code, CAPABILITY_UNAUTHORIZED);
}

#[tokio::test]
async fn request_sends_query_headers_json_body_and_secret_auth() {
    // Arrange
    let token_url = serve("200 OK", r#"{"access_token":"token"}"#).await;
    let url = serve("201 Created", "plain-body").await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("provider")
        .with_secrets(Arc::new(Secrets));
    // Act
    let output = provider
        .invoke_with_context(scoped_invocation(
            HTTP_REQUEST_CAPABILITY,
            "request",
            json!({
                "url": url,
                "method": "POST",
                "query": {"q": "1", "ignored": 2},
                "headers": {
                    "x-trace": "one",
                    "x-multi": ["a", "b", "c"]
                },
                "body": {"hello": "world"},
                "auth": {
                    "type": "oauth2",
                    "grantType": "client_credentials",
                    "tokenUrl": token_url,
                    "clientId": "@secret.client",
                    "clientSecret": "@secret.secret"
                }
            }),
        ))
        .await
        .expect("http");

    // Assert
    assert_eq!(output["statusCode"], 201);
    assert_eq!(output["body"], "plain-body");
    assert_eq!(output["headers"]["content-type"][0], "application/json");
}

#[tokio::test]
async fn request_sends_string_body_without_auth() {
    // Arrange
    let url = serve("200 OK", "{\"ok\":true}").await;
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let output = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": url,
                "method": "PUT",
                "headers": {"x-id": "n1"},
                "body": "raw"
            }),
        )
        .await
        .expect("http");

    // Assert
    assert_eq!(output["statusCode"], 200);
    assert_eq!(output["body"]["ok"], true);
}

#[tokio::test]
async fn request_rejects_invalid_headers_and_plaintext_auth() {
    // Arrange
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let name = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": "https://example.invalid",
                "headers": {"bad name": "value"}
            }),
        )
        .await
        .expect_err("name");
    let value_type = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": "https://example.invalid",
                "headers": {"x-id": {"k": "v"}}
            }),
        )
        .await
        .expect_err("type");
    let header_value = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": "https://example.invalid",
                "headers": {"x-id": "line\nfeed"}
            }),
        )
        .await
        .expect_err("value");
    let auth = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": "https://example.invalid",
                "auth": {"clientId": "plain", "clientSecret": "@secret.secret"}
            }),
        )
        .await
        .expect_err("auth");
    let denied = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            json!({
                "url": "https://example.invalid",
                "auth": {"client_id": "@secret.client", "client_secret": "@secret.secret"}
            }),
        )
        .await
        .expect_err("denied");

    // Assert
    assert_eq!(name.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(value_type.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(header_value.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(auth.code, CAPABILITY_SCHEMA_INCOMPATIBLE);
    assert_eq!(denied.code, CAPABILITY_UNAUTHORIZED);
}

#[tokio::test]
async fn graphql_accepts_optional_fields_and_rejects_non_objects() {
    // Arrange
    let url = serve("200 OK", "{\"data\":{\"ok\":true}}").await;
    let token_url = serve("200 OK", r#"{"access_token":"token"}"#).await;
    let provider = HttpProvider::new([HTTP_GRAPHQL_CAPABILITY])
        .expect("provider")
        .with_secrets(Arc::new(Secrets));

    // Act
    let output = provider
        .invoke_with_context(scoped_invocation(
            HTTP_GRAPHQL_CAPABILITY,
            "graphql",
            json!({
                "endpoint": url,
                "document": "query Q { ok }",
                "operationName": "Q",
                "variables": {"id": 1},
                "persistedQuery": {"sha256Hash": "abc"},
                "auth": {
                    "type": "oauth2",
                    "grantType": "client_credentials",
                    "tokenUrl": token_url,
                    "clientId": "@secret.client",
                    "clientSecret": "@secret.secret"
                }
            }),
        ))
        .await
        .expect("graphql");
    let not_object = provider
        .invoke(HTTP_GRAPHQL_CAPABILITY, json!([]))
        .await
        .expect_err("object");
    let endpoint = provider
        .invoke(HTTP_GRAPHQL_CAPABILITY, json!({"endpoint": ""}))
        .await
        .expect_err("endpoint");

    // Assert
    assert_eq!(output["data"]["ok"], true);
    assert_eq!(not_object.code, CAPABILITY_UNAUTHORIZED);
    assert_eq!(endpoint.code, CAPABILITY_UNAUTHORIZED);
}

#[tokio::test]
async fn invoke_required_rejects_invalid_capability_names() {
    // Arrange
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");
    let requirement = CapabilityRequirement::new("not-a-capability", "sha256:dead", "sha256:beef");

    // Act
    let error = provider
        .invoke_required(&requirement, json!({}))
        .await
        .expect_err("invalid");

    // Assert
    assert_eq!(error.code, CAPABILITY_INVALID);
}

#[test]
fn configured_destination_settings_change_the_effective_origin_limits() {
    // Arrange
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("HTTP provider");
    let default_limit = provider
        .destination_limit("http://127.0.0.1:9")
        .expect("default destination limit");
    let configured = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("HTTP provider")
        .configured(&json!({"destination": {"maxConcurrent": 64, "requestsPerSecond": 0}}))
        .expect("configured HTTP provider");

    // Act
    let configured_limit = configured
        .destination_limit("http://127.0.0.1:9")
        .expect("configured destination limit");

    // Assert
    assert_eq!(default_limit.minimum_interval, Duration::from_millis(10));
    assert_eq!(default_limit.semaphore.available_permits(), 16);
    assert_eq!(configured_limit.minimum_interval, Duration::ZERO);
    assert_eq!(configured_limit.semaphore.available_permits(), 64);
}

async fn run_ready_tasks() {
    for _ in 0..32 {
        yield_now().await;
    }
}

fn spawn_waiters(limit: &Arc<DestinationLimit>, count: usize) -> Vec<TaskJoinHandle<()>> {
    (0..count)
        .map(|_| {
            let limit = Arc::clone(limit);
            spawn(async move {
                drop(limit.acquire().await.expect("destination permit"));
            })
        })
        .collect()
}

fn started(waiters: &[TaskJoinHandle<()>]) -> usize {
    waiters.iter().filter(|waiter| waiter.is_finished()).count()
}

async fn spaced_limit_after_first_start() -> Arc<DestinationLimit> {
    let limit = HttpProvider::new([HTTP_REQUEST_CAPABILITY])
        .expect("HTTP provider")
        .destination_limit("http://127.0.0.1:9")
        .expect("destination limit");
    drop(limit.acquire().await.expect("first permit"));
    limit
}

#[tokio::test(start_paused = true)]
async fn late_wakeups_do_not_push_back_queued_starts() {
    // Arrange
    let limit = spaced_limit_after_first_start().await;
    let waiters = spawn_waiters(&limit, 5);
    run_ready_tasks().await;

    // Act: the timer is serviced long after all five slots are due.
    advance(Duration::from_millis(100)).await;
    run_ready_tasks().await;

    // Assert
    assert_eq!(started(&waiters), 5);
}

#[tokio::test(start_paused = true)]
async fn idle_time_does_not_allow_a_burst() {
    // Arrange
    let limit = spaced_limit_after_first_start().await;
    advance(Duration::from_millis(100)).await;

    // Act
    let waiters = spawn_waiters(&limit, 2);
    run_ready_tasks().await;
    let started_at_once = started(&waiters);
    advance(Duration::from_millis(11)).await;
    run_ready_tasks().await;

    // Assert
    assert_eq!(started_at_once, 1);
    assert_eq!(started(&waiters), 2);
}

#[tokio::test(start_paused = true)]
async fn cancelled_waiter_does_not_consume_a_start_slot() {
    // Arrange
    let limit = spaced_limit_after_first_start().await;
    let cancelled = spawn_waiters(&limit, 3);
    run_ready_tasks().await;
    for waiter in &cancelled {
        waiter.abort();
    }
    run_ready_tasks().await;

    // Act
    let waiters = spawn_waiters(&limit, 1);
    run_ready_tasks().await;
    advance(Duration::from_millis(11)).await;
    run_ready_tasks().await;

    // Assert
    assert_eq!(started(&waiters), 1);
}

#[test]
fn http_capabilities_declare_that_they_await_external_work() {
    // Arrange
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY]).expect("provider");

    // Act
    let request = provider.capability_descriptor(HTTP_REQUEST_CAPABILITY);
    let graphql = provider.capability_descriptor(HTTP_GRAPHQL_CAPABILITY);

    // Assert
    assert!(request.is_some_and(|descriptor| descriptor.awaits_external && descriptor.egress));
    assert!(graphql.is_none());
}
