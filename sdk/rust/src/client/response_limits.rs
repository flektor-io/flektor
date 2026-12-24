use reqwest::Response;

use super::contextual_transport_error;
use crate::client::FlektorError;
use flektor_contracts::domain::error::{ErrorPhase, FlektorError as ErrorEnvelope};

const MEBIBYTE: u64 = 1024 * 1024;
const KIBIBYTE: u64 = 1024;

/// Configures finite byte budgets for decoded unary responses received by the Rust SDK.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ResponseLimits {
    normal_bytes: usize,
    error_bytes: usize,
}

impl ResponseLimits {
    /// Default maximum decoded size of a successful unary response.
    pub const DEFAULT_NORMAL: usize = 8 * 1024 * 1024;
    /// Default maximum retained size of a non-success response body.
    pub const DEFAULT_ERROR: usize = 64 * 1024;
    /// Smallest accepted maximum for a successful response body.
    pub const MIN_NORMAL: u64 = MEBIBYTE;
    /// Largest accepted maximum for a successful response body.
    pub const MAX_NORMAL: u64 = 64 * MEBIBYTE;
    /// Smallest accepted maximum for an error response body.
    pub const MIN_ERROR: u64 = 4 * KIBIBYTE;
    /// Largest accepted maximum for an error response body.
    pub const MAX_ERROR: u64 = 256 * KIBIBYTE;

    /// Validates both budgets and identifies the invalid HostOptions field when validation fails.
    pub fn new(normal: u64, error: u64) -> Result<Self, FlektorError> {
        if !(Self::MIN_NORMAL..=Self::MAX_NORMAL).contains(&normal) {
            return Err(Self::invalid_option(
                "responseMaxBytes",
                Self::MIN_NORMAL,
                Self::MAX_NORMAL,
            ));
        }
        if !(Self::MIN_ERROR..=Self::MAX_ERROR).contains(&error) {
            return Err(Self::invalid_option(
                "errorResponseMaxBytes",
                Self::MIN_ERROR,
                Self::MAX_ERROR,
            ));
        }
        let normal_bytes = usize::try_from(normal).map_err(|_| {
            Self::invalid_option("responseMaxBytes", Self::MIN_NORMAL, Self::MAX_NORMAL)
        })?;
        let error_bytes = usize::try_from(error).map_err(|_| {
            Self::invalid_option("errorResponseMaxBytes", Self::MIN_ERROR, Self::MAX_ERROR)
        })?;
        Ok(Self {
            normal_bytes,
            error_bytes,
        })
    }

    fn invalid_option(field: &str, minimum: u64, maximum: u64) -> FlektorError {
        let envelope = ErrorEnvelope::scoped(
            "engine",
            "INVALID_INPUT",
            ErrorPhase::Planning,
            format!("{field} is outside its supported range"),
        )
        .with_details_object(serde_json::json!({
            "field": field,
            "minimum": minimum,
            "maximum": maximum,
        }));
        FlektorError::from(envelope)
    }

    fn limit_for(&self, success: bool) -> usize {
        if success {
            self.normal_bytes
        } else {
            self.error_bytes
        }
    }
}

impl Default for ResponseLimits {
    fn default() -> Self {
        Self {
            normal_bytes: Self::DEFAULT_NORMAL,
            error_bytes: Self::DEFAULT_ERROR,
        }
    }
}

#[derive(Debug)]
pub(super) enum BodyRead {
    Complete(Vec<u8>),
    Truncated(Vec<u8>),
}

impl BodyRead {
    pub(super) fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::Complete(bytes) | Self::Truncated(bytes) => bytes,
        }
    }

    pub(super) fn into_status_parts(self) -> (Vec<u8>, bool) {
        match self {
            Self::Complete(bytes) => (bytes, false),
            Self::Truncated(bytes) => (bytes, true),
        }
    }
}

impl From<&str> for BodyRead {
    fn from(body: &str) -> Self {
        Self::Complete(body.as_bytes().to_vec())
    }
}

impl From<&String> for BodyRead {
    fn from(body: &String) -> Self {
        Self::Complete(body.as_bytes().to_vec())
    }
}

pub(super) struct BoundedBody {
    limits: ResponseLimits,
}

impl BoundedBody {
    pub(super) fn new(limits: ResponseLimits) -> Self {
        Self { limits }
    }

    pub(super) async fn read(&self, response: Response) -> Result<BodyRead, BoundedBodyError> {
        let status = response.status();
        let success = status.is_success();
        let limit = self.limits.limit_for(success);
        if success
            && response
                .content_length()
                .is_some_and(|length| length > limit as u64)
        {
            return Err(BoundedBodyError::TooLarge {
                status: status.as_u16(),
                limit,
            });
        }

        let mut response = response;
        let mut body = Vec::with_capacity(limit.min(16 * 1024));
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(BoundedBodyError::Transport)?
        {
            let Some(next_len) = body.len().checked_add(chunk.len()) else {
                if success {
                    return Err(BoundedBodyError::TooLarge {
                        status: status.as_u16(),
                        limit,
                    });
                }
                return Ok(BodyRead::Truncated(body));
            };
            if next_len > limit {
                if success {
                    return Err(BoundedBodyError::TooLarge {
                        status: status.as_u16(),
                        limit,
                    });
                }
                let remaining = limit - body.len();
                body.extend_from_slice(&chunk[..remaining]);
                return Ok(BodyRead::Truncated(body));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(BodyRead::Complete(body))
    }
}

#[derive(Debug)]
pub(super) enum BoundedBodyError {
    Transport(reqwest::Error),
    TooLarge { status: u16, limit: usize },
}

impl BoundedBodyError {
    pub(super) fn into_flektor_error(self, request: &serde_json::Value) -> FlektorError {
        match self {
            Self::Transport(source) => contextual_transport_error(source, request),
            Self::TooLarge { status, limit } => {
                let error = ErrorEnvelope::scoped(
                    "sdk",
                    "RESPONSE_TOO_LARGE",
                    ErrorPhase::Dispatch,
                    "remote response exceeded the configured size limit",
                )
                .with_details_object(serde_json::json!({ "limitBytes": limit }));
                FlektorError::Structured {
                    error: Box::new(error),
                    transport_status: Some(status),
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::disallowed_types,
    reason = "The synchronous HTTP fixture owns a blocking test-server thread."
)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;
    use tokio::task::spawn_blocking as TaskSpawnBlocking;

    use reqwest::Response;
    use serde_json::Value;

    use super::super::http_status_error;
    use super::{BodyRead, BoundedBody, BoundedBodyError, ResponseLimits};
    use crate::client;
    use crate::client::{HostOptions, MAX_EVENT_FRAME_BYTES, http_semantic_error};
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use flektor_contracts::domain::error::{ErrorPhase, FlektorError as DomainError};

    struct HttpFixture {
        endpoint: String,
        server: thread::JoinHandle<()>,
    }

    impl HttpFixture {
        fn response(response: String) -> Self {
            Self::bytes(response.into_bytes())
        }

        fn bytes(response: Vec<u8>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind HTTP fixture");
            let endpoint = format!("http://{}", listener.local_addr().expect("fixture address"));
            let server = thread::spawn(move || {
                let (mut socket, _) = listener.accept().expect("accept request");
                let mut request = [0_u8; 4096];
                let _ = socket.read(&mut request).expect("read request");
                socket.write_all(&response).expect("write fixture response");
            });
            Self { endpoint, server }
        }

        async fn get(&self) -> Response {
            client::test_http_client()
                .get(&self.endpoint)
                .send()
                .await
                .expect("request succeeds")
        }

        fn finish(self) {
            self.server.join().expect("fixture thread completes");
        }
    }

    #[test]
    fn response_limit_defaults_match_the_shared_contract() {
        // Arrange
        let options = HostOptions::default();

        // Act
        let limits = ResponseLimits::try_from(&options).expect("default options are valid");

        // Assert
        assert_eq!(limits.normal_bytes, 8 * 1024 * 1024);
        assert_eq!(limits.error_bytes, 64 * 1024);
    }

    #[test]
    fn response_limit_sdk_corpus_matches_rust_defaults_and_frame_limit() {
        // Arrange
        let corpus: Value = serde_json::from_str(include_str!(
            "../../../../sdk/metadata/conformance/response-limit-conformance.json"
        ))
        .expect("shared response-limit corpus");
        let limits = ResponseLimits::default();

        // Act
        let normal_default = corpus["normal"]["default"].as_u64();
        let error_default = corpus["error"]["default"].as_u64();
        let frame_limit = corpus["frame"]["maximum"].as_u64();

        // Assert
        assert_eq!(normal_default, Some(limits.normal_bytes as u64));
        assert_eq!(error_default, Some(limits.error_bytes as u64));
        assert_eq!(frame_limit, Some(MAX_EVENT_FRAME_BYTES as u64));
        assert_eq!(corpus["cases"][1]["expect"], "RESPONSE_TOO_LARGE");
    }

    #[test]
    fn response_limit_host_options_fixture_matches_validated_ranges() {
        // Arrange
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/host-options-response-limits.json"
        ))
        .expect("HostOptions response-limit fixture");
        let options = &fixture["options"];
        let normal = &options["responseMaxBytes"];
        let error = &options["errorResponseMaxBytes"];

        // Act
        let accepted_normal = normal["valid"]
            .as_array()
            .expect("normal valid cases")
            .iter()
            .filter_map(Value::as_u64)
            .all(|value| ResponseLimits::new(value, ResponseLimits::DEFAULT_ERROR as u64).is_ok());
        let accepted_error = error["valid"]
            .as_array()
            .expect("error valid cases")
            .iter()
            .filter_map(Value::as_u64)
            .all(|value| ResponseLimits::new(ResponseLimits::DEFAULT_NORMAL as u64, value).is_ok());
        let rejected_normal = normal["invalid"]
            .as_array()
            .expect("normal invalid cases")
            .iter()
            .filter_map(Value::as_u64)
            .all(|value| ResponseLimits::new(value, ResponseLimits::DEFAULT_ERROR as u64).is_err());
        let rejected_error = error["invalid"]
            .as_array()
            .expect("error invalid cases")
            .iter()
            .filter_map(Value::as_u64)
            .all(|value| {
                ResponseLimits::new(ResponseLimits::DEFAULT_NORMAL as u64, value).is_err()
            });

        // Assert
        assert!(accepted_normal);
        assert!(accepted_error);
        assert!(rejected_normal);
        assert!(rejected_error);
        assert_eq!(normal["default"], ResponseLimits::DEFAULT_NORMAL);
        assert_eq!(error["default"], ResponseLimits::DEFAULT_ERROR);
    }

    #[test]
    fn response_limit_rejects_out_of_range_host_options_with_field_details() {
        // Arrange
        let mut options = HostOptions::default();
        options.limits.response_max_bytes = Some(1024 * 1024 - 1);

        // Act
        let error = ResponseLimits::try_from(&options).expect_err("minimum is enforced");

        // Assert
        let envelope = error.envelope().expect("validation envelope");
        assert_eq!(envelope.code_str(), "INVALID_INPUT");
        assert_eq!(
            envelope
                .details
                .get("field")
                .and_then(|value| value.as_str()),
            Some("responseMaxBytes")
        );
    }

    #[tokio::test]
    async fn response_limit_accepts_a_body_exactly_at_the_limit() {
        // Arrange
        let fixture = HttpFixture::response(
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\n1234".into(),
        );
        let response = fixture.get().await;

        // Act
        let body = BoundedBody::new(ResponseLimits {
            normal_bytes: 4,
            error_bytes: 2,
        })
        .read(response)
        .await
        .expect("body fits the limit");

        // Assert
        assert!(matches!(body, BodyRead::Complete(bytes) if bytes == b"1234"));
        fixture.finish();
    }

    #[tokio::test]
    async fn response_limit_rejects_one_extra_byte() {
        // Arrange
        let fixture = HttpFixture::response(
            "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n12345".into(),
        );
        let response = fixture.get().await;

        // Act
        let error = BoundedBody::new(ResponseLimits {
            normal_bytes: 4,
            error_bytes: 2,
        })
        .read(response)
        .await
        .expect_err("declared response exceeds limit");

        // Assert
        assert!(matches!(
            error,
            BoundedBodyError::TooLarge {
                status: 200,
                limit: 4
            }
        ));
        fixture.finish();
    }

    #[tokio::test]
    async fn response_limit_counts_real_bytes_without_a_content_length() {
        // Arrange
        let fixture = HttpFixture::response(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n4\r\n1234\r\n0\r\n\r\n".into(),
        );
        let response = fixture.get().await;

        // Act
        let body = BoundedBody::new(ResponseLimits {
            normal_bytes: 4,
            error_bytes: 2,
        })
        .read(response)
        .await
        .expect("actual payload fits");

        // Assert
        assert!(matches!(body, BodyRead::Complete(bytes) if bytes == b"1234"));
        fixture.finish();
    }

    #[tokio::test]
    async fn response_limit_counts_decoded_bytes_from_gzip_responses() {
        // Arrange
        let compressed = [
            31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 171, 168, 160, 61, 0, 0, 143, 93, 14, 94, 100, 0, 0,
            0,
        ];
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            compressed.len()
        );
        let mut response = headers.into_bytes();
        response.extend_from_slice(&compressed);
        let fixture = HttpFixture::bytes(response);
        let response = fixture.get().await;

        // Act
        let result = BoundedBody::new(ResponseLimits {
            normal_bytes: 64,
            error_bytes: 16,
        })
        .read(response)
        .await;

        // Assert
        assert!(matches!(
            result,
            Err(BoundedBodyError::TooLarge { limit: 64, .. })
        ));
        fixture.finish();
    }

    #[tokio::test]
    async fn response_limit_counts_chunked_bytes_and_rejects_an_actual_overflow() {
        // Arrange
        let fixture = HttpFixture::response(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\n12345\r\n0\r\n\r\n".into(),
        );
        let response = fixture.get().await;

        // Act
        let result = BoundedBody::new(ResponseLimits {
            normal_bytes: 4,
            error_bytes: 2,
        })
        .read(response)
        .await;

        // Assert
        assert!(matches!(
            result,
            Err(BoundedBodyError::TooLarge { limit: 4, .. })
        ));
        fixture.finish();
    }

    #[tokio::test]
    async fn response_limit_truncates_error_body_and_preserves_status() {
        // Arrange
        let fixture = HttpFixture::response(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 10\r\nConnection: close\r\n\r\nsecretbody".into(),
        );
        let response = fixture.get().await;
        let status = response.status().as_u16();

        // Act
        let body = BoundedBody::new(ResponseLimits {
            normal_bytes: 8,
            error_bytes: 4,
        })
        .read(response)
        .await
        .expect("error body is safely truncated");
        let error = http_status_error(status, body);

        // Assert
        assert_eq!(error.transport_status(), Some(500));
        assert!(format!("{error:?}").contains("[truncated]"));
        assert!(!format!("{error:?}").contains("secretbody"));
        fixture.finish();
    }

    #[tokio::test]
    async fn response_limit_truncated_error_does_not_parse_json_or_retain_secrets() {
        // Arrange
        let body = r#"{"token":"fixture-secret","scope":"engine","code":"NODE_TIMEOUT"}"#;
        let response = format!(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let fixture = HttpFixture::response(response);
        let response = fixture.get().await;

        // Act
        let body = BoundedBody::new(ResponseLimits {
            normal_bytes: 8,
            error_bytes: 32,
        })
        .read(response)
        .await
        .expect("error body is truncated");
        let error = http_status_error(500, body);

        // Assert
        assert_eq!(error.transport_status(), Some(500));
        assert!(error.envelope().is_none());
        let display = error.to_string();
        let debug = format!("{error:?}");
        assert!(!display.contains("fixture-secret"));
        assert!(!debug.contains("fixture-secret"));
        assert!(debug.contains("[truncated]"));
        fixture.finish();
    }

    #[tokio::test]
    async fn response_limit_keeps_small_semantic_error_headers() {
        // Arrange
        let envelope = DomainError::scoped(
            "engine",
            "NODE_TIMEOUT",
            ErrorPhase::NodeRun,
            "provider timed out",
        );
        let encoded = STANDARD.encode(serde_json::to_vec(&envelope).expect("serialize envelope"));
        let fixture = HttpFixture::response(format!(
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nflektor-error-bin: {encoded}\r\nConnection: close\r\n\r\n"
        ));
        let response = fixture.get().await;

        // Act
        let error = http_semantic_error(&response).expect("semantic envelope is preserved");

        // Assert
        assert_eq!(error.transport_status(), Some(503));
        assert_eq!(
            error.envelope().map(|value| value.code_str()),
            Some("NODE_TIMEOUT")
        );
        fixture.finish();
    }

    #[tokio::test]
    async fn response_limit_cancellation_closes_the_open_response() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind HTTP fixture");
        let endpoint = format!("http://{}", listener.local_addr().expect("fixture address"));
        let (body_sent, body_ready) = mpsc::channel();
        let (peer_closed, peer_closed_result) = mpsc::channel();
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept request");
            let mut request = [0_u8; 4096];
            let _ = socket.read(&mut request).expect("read request");
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\na")
                .expect("write partial response");
            body_sent.send(()).expect("signal response body");
            let mut byte = [0_u8; 1];
            let closed = socket.read(&mut byte).expect("observe peer close");
            peer_closed.send(closed).expect("report peer close");
        });
        let response = client::test_http_client()
            .get(endpoint)
            .send()
            .await
            .expect("response headers arrive");
        let read_task = tokio::spawn(async move {
            BoundedBody::new(ResponseLimits::default())
                .read(response)
                .await
        });
        TaskSpawnBlocking(move || {
            body_ready
                .recv_timeout(Duration::from_secs(5))
                .expect("server sent response body")
        })
        .await
        .expect("response synchronization completes");

        // Act
        read_task.abort();
        let _ = read_task.await;
        let received = TaskSpawnBlocking(move || {
            peer_closed_result
                .recv_timeout(Duration::from_secs(5))
                .expect("client closed response after cancellation")
        })
        .await
        .expect("peer close synchronization completes");

        // Assert
        assert_eq!(received, 0);
        server.join().expect("fixture thread completes");
    }

    #[test]
    fn response_limit_rejects_normal_and_error_values_outside_ranges() {
        // Arrange
        let invalid_values = [
            (0, ResponseLimits::DEFAULT_ERROR as u64, "responseMaxBytes"),
            (
                1024 * 1024 - 1,
                ResponseLimits::DEFAULT_ERROR as u64,
                "responseMaxBytes",
            ),
            (
                64 * 1024 * 1024 + 1,
                ResponseLimits::DEFAULT_ERROR as u64,
                "responseMaxBytes",
            ),
            (8 * 1024 * 1024, 3 * 1024, "errorResponseMaxBytes"),
            (8 * 1024 * 1024, 257 * 1024, "errorResponseMaxBytes"),
        ];

        // Act
        let errors = invalid_values
            .iter()
            .map(|(normal, error, _)| ResponseLimits::new(*normal, *error))
            .collect::<Vec<_>>();

        // Assert
        for ((_, _, field), result) in invalid_values.iter().zip(errors) {
            let error = result.expect_err("out-of-range value must fail");
            assert_eq!(
                error
                    .envelope()
                    .and_then(|envelope| envelope.details.get("field"))
                    .and_then(serde_json::Value::as_str),
                Some(*field)
            );
        }
    }
}
