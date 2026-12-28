use bytes::Bytes;
use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError};
use http_body_util::{BodyExt, Full};
use hyper::body::Body as BodyBody;
use hyper::body::{Body, Incoming};
use hyper::client::conn::http1;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::Value;
use std::cmp::Ord as CmpOrd;
use std::cmp::Ordering as CmpOrdering;
use std::cmp::PartialOrd as CmpPartialOrd;
use std::io::Error as IoError;
use std::io::ErrorKind as IoErrorKind;
use std::path::Path;
use std::path::PathBuf as PathPathBuf;
use tokio::net::UnixStream;
use tokio::time::{Instant, timeout_at};

const SUPPORTED_MINIMUM_API: ApiVersion = ApiVersion {
    major: 1,
    minor: 41,
};
const SUPPORTED_MAXIMUM_API: ApiVersion = ApiVersion {
    major: 1,
    minor: 54,
};
const MAX_JSON_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ApiVersion {
    pub(crate) major: u8,
    pub(crate) minor: u8,
}

#[derive(Deserialize)]
struct EngineVersion {
    #[serde(rename = "ApiVersion")]
    api_version: String,
    #[serde(rename = "MinAPIVersion")]
    min_api_version: String,
}

#[derive(Clone)]
pub(crate) struct DockerEngineClient {
    socket: PathPathBuf,
    api_version: Option<ApiVersion>,
    deadline: Instant,
}

pub(crate) struct DockerResponse {
    pub(crate) status: StatusCode,
    pub(crate) body: Vec<u8>,
}

pub(crate) struct DockerLogs {
    pub(crate) stdout: Vec<u8>,
    pub(crate) stderr: Vec<u8>,
    pub(crate) stdout_truncated: bool,
    pub(crate) stderr_truncated: bool,
}

impl DockerEngineClient {
    pub(crate) fn with_deadline(&self, deadline: Instant) -> Self {
        let mut client = self.clone();
        client.deadline = deadline;
        client
    }

    pub(crate) async fn connect(socket: &Path, deadline: Instant) -> Result<Self, OperatorError> {
        let mut client = Self {
            socket: socket.to_path_buf(),
            api_version: None,
            deadline,
        };
        let response = client.raw(Method::GET, "/version", None).await?;
        let status = response.status();
        let body = Self::read_body(response.into_body(), MAX_JSON_RESPONSE_BYTES, deadline).await?;
        if !status.is_success() {
            return Err(Self::status_error(status));
        }
        let version: EngineVersion =
            serde_json::from_slice(&body).map_err(|_| Self::remote_failed())?;
        let server = ApiVersion::parse(&version.api_version)?;
        let minimum = ApiVersion::parse(&version.min_api_version)?;
        if server < SUPPORTED_MINIMUM_API || minimum > SUPPORTED_MAXIMUM_API {
            return Err(OperatorError::new(
                "EXTERNAL_CAPABILITY_UNAVAILABLE",
                "Docker daemon API version is outside the supported range",
            ));
        }
        let selected = server.min(SUPPORTED_MAXIMUM_API);
        if selected < minimum {
            return Err(OperatorError::new(
                "EXTERNAL_CAPABILITY_UNAVAILABLE",
                "Docker daemon API version is outside the supported range",
            ));
        }
        client.api_version = Some(selected);
        Ok(client)
    }

    pub(crate) async fn request_json(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<DockerResponse, OperatorError> {
        let path = self.versioned_path(path)?;
        let body = body
            .map(|value| serde_json::to_vec(&value).map_err(|_| Self::remote_failed()))
            .transpose()?;
        let response = self.raw(method, &path, body).await?;
        let status = response.status();
        let bytes =
            Self::read_body(response.into_body(), MAX_JSON_RESPONSE_BYTES, self.deadline).await?;
        Ok(DockerResponse {
            status,
            body: bytes,
        })
    }

    pub(crate) async fn request_stream(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Response<Incoming>, OperatorError> {
        let path = self.versioned_path(path)?;
        let body = body
            .map(|value| serde_json::to_vec(&value).map_err(|_| Self::remote_failed()))
            .transpose()?;
        self.raw(method, &path, body).await
    }

    pub(crate) async fn read_json_lines<B>(
        &self,
        body: B,
        maximum_line_bytes: usize,
    ) -> Result<(), OperatorError>
    where
        B: Body<Data = Bytes> + Unpin,
    {
        let mut body = body;
        let mut line = Vec::with_capacity(maximum_line_bytes.min(1024));
        loop {
            let frame = timeout_at(self.deadline, body.frame())
                .await
                .map_err(|_| Self::timeout())?;
            let Some(frame) = frame else {
                if !line.is_empty() {
                    Self::validate_progress_line(&line)?;
                }
                return Ok(());
            };
            let frame = frame.map_err(|_| Self::remote_failed())?;
            let Ok(bytes) = frame.into_data() else {
                continue;
            };
            for byte in bytes {
                if byte == b'\n' {
                    Self::validate_progress_line(&line)?;
                    line.clear();
                } else {
                    if line.len() >= maximum_line_bytes {
                        return Err(OperatorError::new(
                            "EXTERNAL_LIMIT_EXCEEDED",
                            "Docker image pull progress exceeded its line bound",
                        ));
                    }
                    line.push(byte);
                }
            }
        }
    }

    pub(crate) async fn read_logs(
        &self,
        body: Incoming,
        maximum_bytes_per_stream: usize,
    ) -> Result<DockerLogs, OperatorError> {
        let mut body = body;
        let mut decoder = DockerLogDecoder::new(maximum_bytes_per_stream);
        loop {
            let frame = timeout_at(self.deadline, body.frame())
                .await
                .map_err(|_| Self::timeout())?;
            let Some(frame) = frame else {
                return decoder.finish();
            };
            let frame = frame.map_err(|_| Self::remote_failed())?;
            if let Ok(bytes) = frame.into_data() {
                decoder.push(&bytes)?;
            }
        }
    }

    fn validate_progress_line(line: &[u8]) -> Result<(), OperatorError> {
        if line.is_empty() {
            return Ok(());
        }
        let value: Value = serde_json::from_slice(line).map_err(|_| Self::remote_failed())?;
        if value.get("error").is_some() || value.get("errorDetail").is_some() {
            return Err(Self::remote_failed());
        }
        Ok(())
    }

    fn versioned_path(&self, path: &str) -> Result<String, OperatorError> {
        let version = self.api_version.ok_or_else(Self::remote_failed)?;
        Ok(format!("/v{}.{}{}", version.major, version.minor, path))
    }

    async fn raw(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<Response<Incoming>, OperatorError> {
        let request = async {
            let stream = UnixStream::connect(&self.socket)
                .await
                .map_err(|error| Self::socket_error(&error))?;
            let (mut sender, connection) = http1::handshake::<_, Full<Bytes>>(TokioIo::new(stream))
                .await
                .map_err(|_| Self::capability_unavailable())?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            let request = Request::builder()
                .method(method)
                .uri(format!("http://docker{path}"))
                .header("host", "docker")
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(body.unwrap_or_default())))
                .map_err(|_| Self::remote_failed())?;
            sender
                .send_request(request)
                .await
                .map_err(|_| Self::capability_unavailable())
        };
        timeout_at(self.deadline, request)
            .await
            .map_err(|_| Self::timeout())?
    }

    async fn read_body<B>(
        body: B,
        maximum_bytes: usize,
        deadline: Instant,
    ) -> Result<Vec<u8>, OperatorError>
    where
        B: BodyBody<Data = Bytes> + Unpin,
    {
        let mut body = body;
        let mut output = Vec::with_capacity(maximum_bytes.min(16 * 1024));
        loop {
            let frame = timeout_at(deadline, body.frame())
                .await
                .map_err(|_| Self::timeout())?;
            let Some(frame) = frame else {
                return Ok(output);
            };
            let frame = frame.map_err(|_| Self::remote_failed())?;
            if let Ok(bytes) = frame.into_data() {
                if output.len().saturating_add(bytes.len()) > maximum_bytes {
                    return Err(OperatorError::new(
                        "EXTERNAL_LIMIT_EXCEEDED",
                        "Docker daemon response exceeded its configured bound",
                    ));
                }
                output.extend_from_slice(&bytes);
            }
        }
    }

    pub(crate) fn status_error(status: StatusCode) -> OperatorError {
        match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => OperatorError::new(
                "EXTERNAL_AUTH_FAILED",
                "Docker daemon rejected the Host authorization",
            ),
            StatusCode::TOO_MANY_REQUESTS => OperatorError::new(
                "EXTERNAL_LIMIT_EXCEEDED",
                "Docker daemon rejected the resource request",
            ),
            _ => Self::remote_failed(),
        }
    }

    fn socket_error(error: &IoError) -> OperatorError {
        if error.kind() == IoErrorKind::PermissionDenied {
            OperatorError::new(
                "EXTERNAL_AUTH_FAILED",
                "Docker daemon socket access was denied",
            )
        } else {
            Self::capability_unavailable()
        }
    }

    pub(crate) fn remote_failed() -> OperatorError {
        OperatorError::new("EXTERNAL_REMOTE_FAILED", "Docker daemon operation failed")
    }

    pub(crate) fn capability_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_CAPABILITY_UNAVAILABLE",
            "Docker daemon is unavailable",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    pub(crate) fn timeout() -> OperatorError {
        OperatorError::new("EXTERNAL_TIMEOUT", "Docker operation exceeded its deadline")
            .with_kind(ConnectorErrorKind::Timeout)
    }
}

struct DockerLogDecoder {
    maximum: usize,
    header: [u8; 8],
    header_length: usize,
    stream: Option<u8>,
    remaining: usize,
    logs: DockerLogs,
}

impl DockerLogDecoder {
    fn new(maximum: usize) -> Self {
        Self {
            maximum,
            header: [0; 8],
            header_length: 0,
            stream: None,
            remaining: 0,
            logs: DockerLogs {
                stdout: Vec::with_capacity(maximum.min(16 * 1024)),
                stderr: Vec::with_capacity(maximum.min(16 * 1024)),
                stdout_truncated: false,
                stderr_truncated: false,
            },
        }
    }

    fn push(&mut self, mut bytes: &[u8]) -> Result<(), OperatorError> {
        while !bytes.is_empty() {
            if self.remaining == 0 {
                let count = (self.header.len() - self.header_length).min(bytes.len());
                self.header[self.header_length..self.header_length + count]
                    .copy_from_slice(&bytes[..count]);
                self.header_length += count;
                bytes = &bytes[count..];
                if self.header_length != self.header.len() {
                    continue;
                }
                if !matches!(self.header[0], 1 | 2) || self.header[1..4] != [0, 0, 0] {
                    return Err(DockerEngineClient::remote_failed());
                }
                self.stream = Some(self.header[0]);
                self.remaining = u32::from_be_bytes([
                    self.header[4],
                    self.header[5],
                    self.header[6],
                    self.header[7],
                ]) as usize;
                self.header_length = 0;
                if self.remaining == 0 {
                    self.stream = None;
                    continue;
                }
            }
            let count = self.remaining.min(bytes.len());
            let stream = self.stream.ok_or_else(DockerEngineClient::remote_failed)?;
            let (output, truncated) = if stream == 1 {
                (&mut self.logs.stdout, &mut self.logs.stdout_truncated)
            } else {
                (&mut self.logs.stderr, &mut self.logs.stderr_truncated)
            };
            let available = self.maximum.saturating_sub(output.len());
            let captured = count.min(available);
            output.extend_from_slice(&bytes[..captured]);
            *truncated |= captured < count;
            bytes = &bytes[count..];
            self.remaining -= count;
            if self.remaining == 0 {
                self.stream = None;
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<DockerLogs, OperatorError> {
        if self.header_length != 0 || self.remaining != 0 {
            return Err(DockerEngineClient::remote_failed());
        }
        Ok(self.logs)
    }
}

impl ApiVersion {
    fn parse(value: &str) -> Result<Self, OperatorError> {
        let (major, minor) = value.split_once('.').ok_or_else(Self::unsupported)?;
        let major = major.parse().map_err(|_| Self::unsupported())?;
        let minor = minor.parse().map_err(|_| Self::unsupported())?;
        Ok(Self { major, minor })
    }

    fn unsupported() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_CAPABILITY_UNAVAILABLE",
            "Docker daemon API version is invalid",
        )
    }
}

impl Default for ApiVersion {
    fn default() -> Self {
        Self { major: 1, minor: 0 }
    }
}

impl CmpOrd for ApiVersion {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        (self.major, self.minor).cmp(&(other.major, other.minor))
    }
}

impl CmpPartialOrd for ApiVersion {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::path::PathBuf;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::{
        StatusCode,
        body::{Body, Frame},
    };
    use tokio::time::Instant;

    use super::{ApiVersion, DockerEngineClient, DockerLogDecoder};

    struct PendingBody;

    impl Body for PendingBody {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            Poll::Pending
        }
    }

    fn client() -> DockerEngineClient {
        DockerEngineClient {
            socket: PathBuf::new(),
            api_version: Some(ApiVersion {
                major: 1,
                minor: 54,
            }),
            deadline: Instant::now() + Duration::from_secs(1),
        }
    }

    #[test]
    fn api_versions_parse_and_order_numerically() {
        // Arrange
        let lower = ApiVersion::parse("1.9").expect("lower API");
        let upper = ApiVersion::parse("1.41").expect("upper API");

        // Act
        let ordered = lower < upper;

        // Assert
        assert!(ordered);
    }

    #[test]
    fn invalid_api_versions_fail_with_a_typed_error() {
        // Arrange
        let invalid = ["", "1", "one.two"];

        // Act
        let errors = invalid.map(ApiVersion::parse);

        // Assert
        assert!(errors.iter().all(Result::is_err));
        assert!(errors.iter().all(|result| {
            result.as_ref().expect_err("invalid version").code == "EXTERNAL_CAPABILITY_UNAVAILABLE"
        }));
    }

    #[test]
    fn multiplexed_logs_are_bounded_per_stream_and_mark_truncation() {
        // Arrange
        let mut decoder = DockerLogDecoder::new(3);
        let mut frame = vec![1, 0, 0, 0, 0, 0, 0, 5];
        frame.extend_from_slice(b"hello");
        frame.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 2]);
        frame.extend_from_slice(b"ok");

        // Act
        decoder.push(&frame).expect("valid Docker log frames");
        let logs = decoder.finish().expect("complete log frames");

        // Assert
        assert_eq!(logs.stdout, b"hel");
        assert_eq!(logs.stderr, b"ok");
        assert!(logs.stdout_truncated);
        assert!(!logs.stderr_truncated);
    }

    #[test]
    fn malformed_multiplexed_log_header_is_rejected() {
        // Arrange
        let mut decoder = DockerLogDecoder::new(3);

        // Act
        let result = decoder.push(&[3, 0, 0, 0, 0, 0, 0, 1, b'x']);

        // Assert
        assert_eq!(
            result.expect_err("invalid stream id").code,
            "EXTERNAL_REMOTE_FAILED"
        );
    }

    #[tokio::test]
    async fn docker_pull_progress_lines_are_bounded_and_validated() {
        // Arrange
        let client = client();
        let progress = Full::new(Bytes::from_static(
            b"{\"status\":\"Pulling\"}\n{\"id\":\"layer\"}",
        ));

        // Act
        let result = client.read_json_lines(progress, 64).await;

        // Assert
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn docker_pull_progress_rejects_invalid_json_and_daemon_errors() {
        // Arrange
        let client = client();
        let invalid_json = Full::new(Bytes::from_static(b"not-json\n"));
        let daemon_error = Full::new(Bytes::from_static(b"{\"errorDetail\":{}}\n"));

        // Act
        let invalid_json_error = client
            .read_json_lines(invalid_json, 64)
            .await
            .expect_err("invalid JSON progress is rejected");
        let daemon_error = client
            .read_json_lines(daemon_error, 64)
            .await
            .expect_err("daemon errors in progress are rejected");

        // Assert
        assert_eq!(invalid_json_error.code, "EXTERNAL_REMOTE_FAILED");
        assert_eq!(daemon_error.code, "EXTERNAL_REMOTE_FAILED");
    }

    #[tokio::test]
    async fn docker_pull_progress_rejects_oversized_lines_and_expired_deadlines() {
        // Arrange
        let engine_client = client();
        let oversized = Full::new(Bytes::from_static(b"1234"));
        let mut expired = client();
        expired.deadline = Instant::now() - Duration::from_millis(1);
        let pending = PendingBody;

        // Act
        let size_error = engine_client
            .read_json_lines(oversized, 3)
            .await
            .expect_err("oversized progress line is rejected");
        let timeout_error = expired
            .read_json_lines(pending, 3)
            .await
            .expect_err("expired progress deadline is reported");

        // Assert
        assert_eq!(size_error.code, "EXTERNAL_LIMIT_EXCEEDED");
        assert_eq!(timeout_error.code, "EXTERNAL_TIMEOUT");
    }

    #[test]
    fn docker_requests_use_the_negotiated_api_version() {
        // Arrange
        let client = client();

        // Act
        let path = client.versioned_path("/containers");

        // Assert
        assert_eq!(path.expect("negotiated version"), "/v1.54/containers");
        assert_eq!(
            DockerEngineClient::status_error(StatusCode::FORBIDDEN).code,
            "EXTERNAL_AUTH_FAILED"
        );
        assert_eq!(
            DockerEngineClient::status_error(StatusCode::TOO_MANY_REQUESTS).code,
            "EXTERNAL_LIMIT_EXCEEDED"
        );
    }
}
