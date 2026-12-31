use futures::stream::unfold as StreamUnfold;
use std::{net::IpAddr, str, sync::Arc, time::Duration};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::ports::{ArtifactStream, DEFAULT_BLOB_MAX_BYTES};
use flektor_contracts::telemetry::names;
use flektor_contracts::tls;
use flektor_plugin_sdk::SecretHandleResolver;
use futures::StreamExt;
use hmac::{Hmac, KeyInit, Mac};
use metrics::counter;
use reqwest::{
    Client, Method, Response, StatusCode,
    header::{CONTENT_TYPE, HeaderMap, HeaderValue, RANGE, RETRY_AFTER},
    redirect::Policy,
};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use tokio::time::sleep;
use url::Url;
use zeroize::Zeroizing;

use super::credentials::{S3CredentialProvider, S3Credentials, S3SecretHandleCredentials};

type HmacSha256 = Hmac<Sha256>;

pub const MIN_S3_TIMEOUT: Duration = Duration::from_millis(1);
pub const MAX_S3_TIMEOUT: Duration = Duration::from_secs(60 * 60);
pub const DEFAULT_S3_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_S3_MAX_RETRIES: u8 = 3;
pub const MAX_S3_MAX_RETRIES: u8 = 5;
pub const DEFAULT_S3_MAX_RETRY_AFTER: Duration = Duration::from_secs(60);
pub const MIN_S3_PART_SIZE: usize = 5 * 1024 * 1024;
pub const DEFAULT_S3_PART_SIZE: usize = 8 * 1024 * 1024;
pub const MAX_S3_PART_SIZE: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum S3AddressingStyle {
    #[default]
    Path,
    VirtualHosted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3ServerSideEncryption {
    Aes256,
    /// SSE-KMS. [`S3Options::kms_key_id`] names the key.
    AwsKms,
}

impl S3ServerSideEncryption {
    fn header_value(self) -> &'static str {
        match self {
            Self::Aes256 => "AES256",
            Self::AwsKms => "aws:kms",
        }
    }
}

#[derive(Clone)]
pub struct S3CredentialHandles {
    pub access_key: String,
    pub secret_key: String,
}

#[derive(Clone, Debug)]
pub struct S3Options {
    pub endpoint: Url,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub addressing: S3AddressingStyle,
    pub timeout: Duration,
    pub max_retries: u8,
    pub max_retry_after: Duration,
    pub part_size: usize,
    pub max_blob_bytes: usize,
    pub server_side_encryption: Option<S3ServerSideEncryption>,
    /// The key of SSE-KMS. Without it, S3 uses the AWS managed key.
    pub kms_key_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3UploadedPart {
    pub part_number: u16,
    pub etag: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3ObjectPage {
    pub keys: Vec<String>,
    pub next_continuation_token: Option<String>,
}

struct S3Request<'a> {
    method: Method,
    key: &'a str,
    query: &'a [(String, String)],
    payload: Bytes,
    content_type: Option<&'a str>,
    not_found_is_success: bool,
    encrypt_object: bool,
    range: Option<String>,
}

impl S3Options {
    pub fn new(endpoint: Url, region: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self {
            endpoint,
            region: region.into(),
            bucket: bucket.into(),
            prefix: "flektor/v1".into(),
            addressing: S3AddressingStyle::Path,
            timeout: DEFAULT_S3_TIMEOUT,
            max_retries: DEFAULT_S3_MAX_RETRIES,
            max_retry_after: DEFAULT_S3_MAX_RETRY_AFTER,
            part_size: DEFAULT_S3_PART_SIZE,
            max_blob_bytes: DEFAULT_BLOB_MAX_BYTES,
            server_side_encryption: None,
            kms_key_id: None,
        }
    }

    pub fn with_server_side_encryption(mut self, encryption: S3ServerSideEncryption) -> Self {
        self.server_side_encryption = Some(encryption);
        self
    }

    /// Encrypts objects with SSE-KMS under `key_id`.
    pub fn with_kms_key(mut self, key_id: impl Into<String>) -> Self {
        self.server_side_encryption = Some(S3ServerSideEncryption::AwsKms);
        self.kms_key_id = Some(key_id.into());
        self
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        let host = self.endpoint.host_str().unwrap_or_default();
        let normalized_host = host.trim_matches(['[', ']']);
        let loopback = matches!(normalized_host, "localhost" | "127.0.0.1" | "::1");
        if !matches!(self.endpoint.scheme(), "https")
            && !(self.endpoint.scheme() == "http" && loopback)
        {
            return Err(Self::invalid_options());
        }
        if self.endpoint.username() != ""
            || self.endpoint.password().is_some()
            || self.endpoint.query().is_some()
            || self.endpoint.fragment().is_some()
            || self.region.trim().is_empty()
            || self.bucket.trim().is_empty()
            || self.bucket.contains('/')
            || self.prefix.starts_with('/')
            || self
                .prefix
                .split('/')
                .any(|segment| matches!(segment, "." | ".."))
            || self.timeout < MIN_S3_TIMEOUT
            || self.timeout > MAX_S3_TIMEOUT
            || self.max_retries > MAX_S3_MAX_RETRIES
            || self.max_retry_after > DEFAULT_S3_MAX_RETRY_AFTER
            || !(MIN_S3_PART_SIZE..=MAX_S3_PART_SIZE).contains(&self.part_size)
            || self.max_blob_bytes == 0
            || self.max_blob_bytes > DEFAULT_BLOB_MAX_BYTES
        {
            return Err(Self::invalid_options());
        }
        if self.kms_key_id.as_ref().is_some_and(|key| {
            self.server_side_encryption != Some(S3ServerSideEncryption::AwsKms)
                || key.is_empty()
                || key.len() > 2048
                || !key.bytes().all(|byte| byte.is_ascii_graphic())
        }) {
            return Err(Self::invalid_options());
        }
        if self.addressing == S3AddressingStyle::VirtualHosted
            && normalized_host.parse::<IpAddr>().is_ok()
        {
            return Err(Self::invalid_options());
        }
        Ok(())
    }

    fn invalid_options() -> CoreError {
        CoreError::Blob {
            reason: "S3 configuration is invalid or outside supported limits".into(),
        }
    }
}

#[derive(Clone)]
pub struct S3Client {
    options: S3Options,
    credentials: Arc<dyn S3CredentialProvider>,
    http: Client,
}

impl S3Client {
    pub fn new(
        options: S3Options,
        handles: S3CredentialHandles,
        resolver: Arc<dyn SecretHandleResolver>,
    ) -> Result<Self, CoreError> {
        if handles.access_key.trim().is_empty() || handles.secret_key.trim().is_empty() {
            return Err(S3Options::invalid_options());
        }
        Self::with_credentials(
            options,
            Arc::new(S3SecretHandleCredentials::new(handles, resolver)),
        )
    }

    /// Creates a client that asks `credentials` before every request.
    pub fn with_credentials(
        options: S3Options,
        credentials: Arc<dyn S3CredentialProvider>,
    ) -> Result<Self, CoreError> {
        options.validate()?;
        tls::initialize_tls_provider().map_err(|_| Self::request_error())?;
        let http = Client::builder()
            .redirect(Policy::none())
            .build()
            .map_err(|_| Self::request_error())?;
        Ok(Self {
            options,
            credentials,
            http,
        })
    }

    pub fn options(&self) -> &S3Options {
        &self.options
    }

    pub async fn put_object(
        &self,
        context: &NodeContext,
        key: &str,
        payload: Bytes,
        content_type: &str,
    ) -> Result<(), CoreError> {
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::PUT,
                    key,
                    query: &[],
                    payload,
                    content_type: Some(content_type),
                    not_found_is_success: false,
                    encrypt_object: true,
                    range: None,
                },
            )
            .await?;
        if !response.status().is_success() {
            return Err(Self::request_error());
        }
        Ok(())
    }

    pub async fn get_object(
        &self,
        context: &NodeContext,
        key: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>, CoreError> {
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::GET,
                    key,
                    query: &[],
                    payload: Bytes::new(),
                    content_type: None,
                    not_found_is_success: false,
                    encrypt_object: false,
                    range: None,
                },
            )
            .await?;
        let length = response.content_length().unwrap_or_default();
        if length > max_bytes as u64 {
            return Err(CoreError::Blob {
                reason: "S3 object exceeds the configured limit".into(),
            });
        }
        let capacity = usize::try_from(length).unwrap_or_default().min(max_bytes);
        let mut body = Vec::with_capacity(capacity);
        let mut stream = response.bytes_stream();
        while let Some(chunk) = tokio::select! {
            biased;
            () = context.cancellation.cancelled() => return Err(Self::cancelled_error()),
            chunk = stream.next() => chunk,
        } {
            let chunk = chunk.map_err(|_| Self::request_error())?;
            if chunk.len() > max_bytes.saturating_sub(body.len()) {
                return Err(CoreError::Blob {
                    reason: "S3 object exceeds the configured limit".into(),
                });
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }

    pub async fn get_object_stream(
        &self,
        context: &NodeContext,
        key: &str,
        max_bytes: u64,
    ) -> Result<ArtifactStream, CoreError> {
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::GET,
                    key,
                    query: &[],
                    payload: Bytes::new(),
                    content_type: None,
                    not_found_is_success: false,
                    encrypt_object: false,
                    range: None,
                },
            )
            .await?;
        if response
            .content_length()
            .is_some_and(|length| length > max_bytes)
        {
            return Err(CoreError::Blob {
                reason: "S3 object exceeds the configured limit".into(),
            });
        }
        let cancellation = context.cancellation.clone();
        let stream = response.bytes_stream();
        Ok(Box::pin(StreamUnfold(
            (stream, cancellation, 0_u64, false),
            move |(mut stream, cancellation, mut total, terminated)| async move {
                if terminated {
                    return None;
                }
                let result = tokio::select! {
                    biased;
                    () = cancellation.cancelled() => Err(Self::cancelled_error()),
                    chunk = stream.next() => match chunk {
                        Some(Ok(chunk)) => {
                            let length = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                            if length > max_bytes.saturating_sub(total) {
                                Err(CoreError::Blob { reason: "S3 object exceeds the configured limit".into() })
                            } else {
                                total = total.saturating_add(length);
                                Ok(chunk.to_vec())
                            }
                        }
                        Some(Err(_)) => Err(Self::request_error()),
                        None => return None,
                    }
                };
                let failed = result.is_err();
                Some((result, (stream, cancellation, total, failed)))
            },
        )))
    }

    /// Reads `byte_count` bytes from `offset`. The store has to honor the range.
    pub async fn get_object_range(
        &self,
        context: &NodeContext,
        key: &str,
        offset: u64,
        byte_count: u64,
    ) -> Result<Vec<u8>, CoreError> {
        let last = byte_count
            .checked_sub(1)
            .and_then(|length| offset.checked_add(length))
            .ok_or_else(S3Options::invalid_options)?;
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::GET,
                    key,
                    query: &[],
                    payload: Bytes::new(),
                    content_type: None,
                    not_found_is_success: false,
                    encrypt_object: false,
                    range: Some(format!("bytes={offset}-{last}")),
                },
            )
            .await?;
        if response.status() != StatusCode::PARTIAL_CONTENT {
            return Err(Self::request_error());
        }
        let expected = usize::try_from(byte_count).map_err(|_| S3Options::invalid_options())?;
        let body = Self::read_limited_body(response, expected, context).await?;
        if body.len() != expected {
            return Err(Self::request_error());
        }
        Ok(body)
    }

    pub async fn delete_object(&self, context: &NodeContext, key: &str) -> Result<(), CoreError> {
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::DELETE,
                    key,
                    query: &[],
                    payload: Bytes::new(),
                    content_type: None,
                    not_found_is_success: true,
                    encrypt_object: false,
                    range: None,
                },
            )
            .await?;
        if response.status().is_success() || response.status() == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(Self::request_error())
        }
    }

    pub async fn head_object(&self, context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::HEAD,
                    key,
                    query: &[],
                    payload: Bytes::new(),
                    content_type: None,
                    not_found_is_success: true,
                    encrypt_object: false,
                    range: None,
                },
            )
            .await?;
        match response.status() {
            status if status.is_success() => Ok(true),
            StatusCode::NOT_FOUND => Ok(false),
            _ => Err(Self::request_error()),
        }
    }

    pub async fn create_multipart_upload(
        &self,
        context: &NodeContext,
        key: &str,
        content_type: &str,
    ) -> Result<String, CoreError> {
        let query = [("uploads".into(), String::new())];
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::POST,
                    key,
                    query: &query,
                    payload: Bytes::new(),
                    content_type: Some(content_type),
                    not_found_is_success: false,
                    encrypt_object: true,
                    range: None,
                },
            )
            .await?;
        let body = Self::read_limited_body(response, 16 * 1024, context).await?;
        let body = str::from_utf8(&body).map_err(|_| Self::request_error())?;
        let upload_id = Self::xml_tag(body, "UploadId").ok_or_else(Self::request_error)?;
        if upload_id.is_empty() || upload_id.len() > 4096 {
            return Err(Self::request_error());
        }
        Ok(upload_id)
    }

    pub async fn upload_part(
        &self,
        context: &NodeContext,
        key: &str,
        upload_id: &str,
        part_number: u16,
        payload: Bytes,
        final_part: bool,
    ) -> Result<S3UploadedPart, CoreError> {
        if part_number == 0
            || usize::from(part_number) > 10_000
            || upload_id.is_empty()
            || upload_id.len() > 4096
            || payload.is_empty()
            || payload.len() > self.options.part_size
            || (!final_part && payload.len() < MIN_S3_PART_SIZE)
        {
            return Err(S3Options::invalid_options());
        }
        let query = [
            ("partNumber".into(), part_number.to_string()),
            ("uploadId".into(), upload_id.into()),
        ];
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::PUT,
                    key,
                    query: &query,
                    payload,
                    content_type: None,
                    not_found_is_success: false,
                    encrypt_object: false,
                    range: None,
                },
            )
            .await?;
        let etag = response
            .headers()
            .get("etag")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty() && value.len() <= 1024)
            .ok_or_else(Self::request_error)?
            .to_owned();
        Ok(S3UploadedPart { part_number, etag })
    }

    pub async fn complete_multipart_upload(
        &self,
        context: &NodeContext,
        key: &str,
        upload_id: &str,
        parts: &[S3UploadedPart],
    ) -> Result<(), CoreError> {
        if upload_id.is_empty()
            || upload_id.len() > 4096
            || parts.is_empty()
            || parts.len() > 10_000
            || parts.iter().any(|part| {
                part.part_number == 0
                    || part.part_number > 10_000
                    || part.etag.is_empty()
                    || part.etag.len() > 1024
            })
            || parts
                .windows(2)
                .any(|adjacent| adjacent[0].part_number >= adjacent[1].part_number)
        {
            return Err(S3Options::invalid_options());
        }
        let mut body = String::from("<CompleteMultipartUpload>");
        for part in parts {
            body.push_str("<Part><PartNumber>");
            body.push_str(&part.part_number.to_string());
            body.push_str("</PartNumber><ETag>");
            body.push_str(&Self::xml_escape(&part.etag));
            body.push_str("</ETag></Part>");
        }
        body.push_str("</CompleteMultipartUpload>");
        let query = [("uploadId".into(), upload_id.into())];
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::POST,
                    key,
                    query: &query,
                    payload: Bytes::from(body),
                    content_type: Some("application/xml"),
                    not_found_is_success: false,
                    encrypt_object: false,
                    range: None,
                },
            )
            .await?;
        let body = Self::read_limited_body(response, 64 * 1024, context).await?;
        if String::from_utf8_lossy(&body).contains("<Error>") {
            return Err(Self::request_error());
        }
        Ok(())
    }

    pub async fn abort_multipart_upload(
        &self,
        context: &NodeContext,
        key: &str,
        upload_id: &str,
    ) -> Result<(), CoreError> {
        if upload_id.is_empty() || upload_id.len() > 4096 {
            return Err(S3Options::invalid_options());
        }
        let query = [("uploadId".into(), upload_id.into())];
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::DELETE,
                    key,
                    query: &query,
                    payload: Bytes::new(),
                    content_type: None,
                    not_found_is_success: true,
                    encrypt_object: false,
                    range: None,
                },
            )
            .await?;
        if response.status().is_success() || response.status() == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(Self::request_error())
        }
    }

    pub async fn list_objects_v2(
        &self,
        context: &NodeContext,
        continuation_token: Option<&str>,
        max_keys: u16,
    ) -> Result<S3ObjectPage, CoreError> {
        if max_keys == 0 || max_keys > 1000 {
            return Err(S3Options::invalid_options());
        }
        let mut query = vec![
            ("list-type".into(), "2".into()),
            ("max-keys".into(), max_keys.to_string()),
        ];
        if !self.options.prefix.is_empty() {
            query.push((
                "prefix".into(),
                format!("{}/", self.options.prefix.trim_end_matches('/')),
            ));
        }
        if let Some(token) = continuation_token {
            if token.is_empty() || token.len() > 4096 {
                return Err(S3Options::invalid_options());
            }
            query.push(("continuation-token".into(), token.into()));
        }
        let response = self
            .execute(
                context,
                S3Request {
                    method: Method::GET,
                    key: "",
                    query: &query,
                    payload: Bytes::new(),
                    content_type: None,
                    not_found_is_success: false,
                    encrypt_object: false,
                    range: None,
                },
            )
            .await?;
        let body = Self::read_limited_body(response, 2 * 1024 * 1024, context).await?;
        let body = str::from_utf8(&body).map_err(|_| Self::request_error())?;
        let keys = Self::xml_tag_values(body, "Key", "Contents")?;
        if keys.len() > usize::from(max_keys) {
            return Err(Self::request_error());
        }
        let truncated = Self::xml_tag(body, "IsTruncated")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        let next_continuation_token = if truncated {
            Some(Self::xml_tag(body, "NextContinuationToken").ok_or_else(Self::request_error)?)
        } else {
            None
        };
        Ok(S3ObjectPage {
            keys,
            next_continuation_token,
        })
    }

    pub fn object_key(&self, suffix: &str) -> Result<String, CoreError> {
        if suffix.is_empty()
            || suffix.starts_with('/')
            || suffix.split('/').any(|part| matches!(part, "." | ".."))
        {
            return Err(S3Options::invalid_options());
        }
        let prefix = self.options.prefix.trim_end_matches('/');
        if prefix.is_empty() {
            Ok(suffix.to_owned())
        } else {
            Ok(format!("{prefix}/{suffix}"))
        }
    }

    async fn read_limited_body(
        response: Response,
        max_bytes: usize,
        context: &NodeContext,
    ) -> Result<Vec<u8>, CoreError> {
        let length = response.content_length().unwrap_or_default();
        if length > max_bytes as u64 {
            return Err(Self::request_error());
        }
        let mut body = Vec::with_capacity(usize::try_from(length).unwrap_or_default());
        let mut stream = response.bytes_stream();
        while let Some(chunk) = tokio::select! {
            biased;
            () = context.cancellation.cancelled() => return Err(Self::cancelled_error()),
            chunk = stream.next() => chunk,
        } {
            let chunk = chunk.map_err(|_| Self::request_error())?;
            if chunk.len() > max_bytes.saturating_sub(body.len()) {
                return Err(Self::request_error());
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }

    fn xml_tag(body: &str, tag: &str) -> Option<String> {
        let values = Self::xml_tag_values(body, tag, "").ok()?;
        (values.len() == 1)
            .then(|| values.into_iter().next())
            .flatten()
    }

    fn xml_tag_values(body: &str, tag: &str, within: &str) -> Result<Vec<String>, CoreError> {
        if !within.is_empty() {
            let open = format!("<{within}>");
            let close = format!("</{within}>");
            let mut rest = body;
            let mut values = Vec::new();
            while let Some(section_start) = rest.find(&open) {
                rest = &rest[section_start + open.len()..];
                let section_end = rest.find(&close).ok_or_else(Self::request_error)?;
                values.extend(Self::xml_tag_values(&rest[..section_end], tag, "")?);
                rest = &rest[section_end + close.len()..];
            }
            return Ok(values);
        }
        let open = format!("<{tag}>");
        let close = format!("</{tag}>");
        let mut rest = body;
        let mut values = Vec::new();
        while let Some(start) = rest.find(&open) {
            rest = &rest[start + open.len()..];
            let end = rest.find(&close).ok_or_else(Self::request_error)?;
            values.push(Self::xml_unescape(&rest[..end])?);
            rest = &rest[end + close.len()..];
        }
        Ok(values)
    }

    fn aws_encode(value: &[u8]) -> String {
        let mut encoded = String::with_capacity(value.len());
        for byte in value {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
                encoded.push(char::from(*byte));
            } else {
                encoded.push('%');
                encoded.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
                encoded.push(char::from(b"0123456789ABCDEF"[(byte & 0x0f) as usize]));
            }
        }
        encoded
    }

    fn xml_unescape(value: &str) -> Result<String, CoreError> {
        let mut output = String::with_capacity(value.len());
        let mut rest = value;
        while let Some(offset) = rest.find('&') {
            output.push_str(&rest[..offset]);
            rest = &rest[offset + 1..];
            let end = rest.find(';').ok_or_else(Self::request_error)?;
            let entity = &rest[..end];
            match entity {
                "amp" => output.push('&'),
                "lt" => output.push('<'),
                "gt" => output.push('>'),
                "quot" => output.push('"'),
                "apos" => output.push('\''),
                _ if entity.starts_with("#x") => {
                    let code =
                        u32::from_str_radix(&entity[2..], 16).map_err(|_| Self::request_error())?;
                    output.push(char::from_u32(code).ok_or_else(Self::request_error)?);
                }
                _ if entity.starts_with('#') => {
                    let code = entity[1..]
                        .parse::<u32>()
                        .map_err(|_| Self::request_error())?;
                    output.push(char::from_u32(code).ok_or_else(Self::request_error)?);
                }
                _ => return Err(Self::request_error()),
            }
            rest = &rest[end + 1..];
        }
        output.push_str(rest);
        Ok(output)
    }

    fn xml_escape(value: &str) -> String {
        value
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
            .replace('\'', "&apos;")
    }

    fn object_url(&self, key: &str, query: &[(String, String)]) -> Result<Url, CoreError> {
        if key.starts_with('/') || key.split('/').any(|part| matches!(part, "." | "..")) {
            return Err(S3Options::invalid_options());
        }
        let mut url = self.options.endpoint.clone();
        if self.options.addressing == S3AddressingStyle::VirtualHosted {
            let host = url.host_str().ok_or_else(Self::request_error)?;
            url.set_host(Some(&format!("{}.{host}", self.options.bucket)))
                .map_err(|_| S3Options::invalid_options())?;
        }
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| S3Options::invalid_options())?;
            segments.pop_if_empty();
            if self.options.addressing == S3AddressingStyle::Path {
                segments.push(&self.options.bucket);
            }
            for segment in key.split('/') {
                segments.push(segment);
            }
        }
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (name, value) in query {
                pairs.append_pair(name, value);
            }
        }
        Ok(url)
    }

    async fn execute(
        &self,
        context: &NodeContext,
        request: S3Request<'_>,
    ) -> Result<Response, CoreError> {
        let operation = Self::metric_operation(&request.method);
        let result = self.execute_inner(context, request).await;
        let outcome = if result.is_ok() { "success" } else { "failure" };
        counter!(names::S3_OBJECT_OPERATIONS_TOTAL, "operation" => operation, "outcome" => outcome)
            .increment(1);
        result
    }

    async fn execute_inner(
        &self,
        context: &NodeContext,
        request: S3Request<'_>,
    ) -> Result<Response, CoreError> {
        let S3Request {
            method,
            key,
            query,
            payload,
            content_type,
            not_found_is_success,
            encrypt_object,
            range,
        } = request;
        let url = self.object_url(key, query)?;
        let operation_timeout = self.request_timeout(context)?;
        let started = Instant::now();
        let mut attempt = 0;
        loop {
            let credentials = tokio::select! {
                biased;
                () = context.cancellation.cancelled() => return Err(Self::cancelled_error()),
                credentials = self.credentials.credentials() => credentials?,
            };
            let encryption = encrypt_object
                .then_some(self.options.server_side_encryption)
                .flatten();
            let headers = self.signed_headers(&method, &url, &payload, &credentials, encryption)?;
            let mut request = self
                .http
                .request(method.clone(), url.clone())
                .headers(headers);
            if let Some(content_type) = content_type {
                request = request.header(CONTENT_TYPE, content_type);
            }
            if let Some(range) = &range {
                request = request.header(RANGE, range);
            }
            let request_timeout = operation_timeout.saturating_sub(started.elapsed());
            if request_timeout.is_zero() {
                return Err(Self::deadline_error());
            }
            let result = tokio::select! {
                biased;
                () = context.cancellation.cancelled() => return Err(Self::cancelled_error()),
                result = request.timeout(request_timeout).body(payload.clone()).send() => result,
            };
            match result {
                Ok(response)
                    if response.status().is_success()
                        || (not_found_is_success && response.status() == StatusCode::NOT_FOUND) =>
                {
                    return Ok(response);
                }
                Ok(response)
                    if response.status().is_server_error()
                        || response.status() == StatusCode::TOO_MANY_REQUESTS =>
                {
                    if attempt >= self.options.max_retries {
                        return Err(Self::request_error());
                    }
                    let delay =
                        Self::retry_delay(&response, attempt, self.options.max_retry_after)?;
                    Self::wait_retry(context, request_timeout, delay).await?;
                }
                Ok(_) => return Err(Self::request_error()),
                Err(error) if error.is_timeout() => return Err(Self::deadline_error()),
                Err(_) if attempt < self.options.max_retries => {
                    Self::wait_retry(context, request_timeout, Self::backoff(attempt)).await?;
                }
                Err(_) => return Err(Self::request_error()),
            }
            attempt += 1;
        }
    }

    fn metric_operation(method: &Method) -> &'static str {
        match *method {
            Method::GET => "get",
            Method::PUT => "put",
            Method::HEAD => "head",
            Method::DELETE => "delete",
            Method::POST => "post",
            _ => "other",
        }
    }

    fn signed_headers(
        &self,
        method: &Method,
        url: &Url,
        payload: &[u8],
        credentials: &S3Credentials,
        encryption: Option<S3ServerSideEncryption>,
    ) -> Result<HeaderMap, CoreError> {
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let host = match url.port() {
            Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
            None => url.host_str().unwrap_or_default().to_owned(),
        };
        let payload_hash = hex::encode(Sha256::digest(payload));
        // SigV4 signs the headers in the lexical order of their names.
        let mut signed = vec![
            ("x-amz-content-sha256", payload_hash.as_str()),
            ("x-amz-date", amz_date.as_str()),
        ];
        if let Some(token) = &credentials.session_token {
            signed.push(("x-amz-security-token", token.as_str()));
        }
        if let Some(encryption) = encryption {
            signed.push(("x-amz-server-side-encryption", encryption.header_value()));
            if let Some(key_id) = &self.options.kms_key_id {
                signed.push((
                    "x-amz-server-side-encryption-aws-kms-key-id",
                    key_id.as_str(),
                ));
            }
        }
        let mut signed_headers = String::from("host");
        let mut canonical_headers = Zeroizing::new(format!("host:{host}\n"));
        for (name, value) in &signed {
            signed_headers.push(';');
            signed_headers.push_str(name);
            canonical_headers.push_str(name);
            canonical_headers.push(':');
            canonical_headers.push_str(value);
            canonical_headers.push('\n');
        }
        let mut query_pairs: Vec<(String, String)> = url
            .query_pairs()
            .map(|(name, value)| {
                (
                    Self::aws_encode(name.as_bytes()),
                    Self::aws_encode(value.as_bytes()),
                )
            })
            .collect();
        query_pairs.sort_unstable();
        let canonical_query = query_pairs
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>()
            .join("&");
        let canonical_request = Zeroizing::new(format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method.as_str(),
            url.path(),
            canonical_query,
            canonical_headers.as_str(),
            signed_headers,
            payload_hash,
        ));
        let credential_scope = format!("{date_stamp}/{}/s3/aws4_request", self.options.region);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );
        let secret = Zeroizing::new(format!("AWS4{}", credentials.secret_key.as_str()));
        let date_key = Zeroizing::new(Self::hmac(secret.as_bytes(), date_stamp.as_bytes())?);
        let region_key = Zeroizing::new(Self::hmac(&date_key[..], self.options.region.as_bytes())?);
        let service_key = Zeroizing::new(Self::hmac(&region_key[..], b"s3")?);
        let signing_key = Zeroizing::new(Self::hmac(&service_key[..], b"aws4_request")?);
        let signature = hex::encode(Self::hmac(&signing_key[..], string_to_sign.as_bytes())?);
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
            credentials.access_key.as_str()
        );
        let mut headers = HeaderMap::new();
        for (name, value) in signed {
            let mut value: HeaderValue = value.parse().map_err(|_| Self::request_error())?;
            value.set_sensitive(name == "x-amz-security-token");
            headers.insert(name, value);
        }
        headers.insert(
            "authorization",
            authorization.parse().map_err(|_| Self::request_error())?,
        );
        Ok(headers)
    }

    fn hmac(key: &[u8], value: &[u8]) -> Result<[u8; 32], CoreError> {
        let mut mac =
            <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| Self::request_error())?;
        mac.update(value);
        Ok(mac.finalize().into_bytes().into())
    }

    fn request_timeout(&self, context: &NodeContext) -> Result<Duration, CoreError> {
        let timeout = if let Some(deadline) = context.execution.deadline_at {
            let remaining = deadline
                .signed_duration_since(context.now())
                .to_std()
                .map_err(|_| Self::deadline_error())?;
            self.options.timeout.min(remaining)
        } else {
            self.options.timeout
        };
        if timeout.is_zero() {
            return Err(Self::deadline_error());
        }
        Ok(timeout)
    }

    fn retry_delay(
        response: &Response,
        attempt: u8,
        max_retry_after: Duration,
    ) -> Result<Duration, CoreError> {
        let Some(value) = response.headers().get(RETRY_AFTER) else {
            return Ok(Self::backoff(attempt));
        };
        let value = value.to_str().map_err(|_| Self::request_error())?;
        let delay = Self::retry_after_delay(value, Utc::now())?;
        if delay > max_retry_after {
            return Err(Self::request_error());
        }
        Ok(delay)
    }

    fn retry_after_delay(value: &str, now: DateTime<Utc>) -> Result<Duration, CoreError> {
        let delay = match value.parse::<u64>() {
            Ok(seconds) => Duration::from_secs(seconds),
            Err(_) => {
                let deadline = DateTime::parse_from_rfc2822(value)
                    .map_err(|_| Self::request_error())?
                    .with_timezone(&Utc);
                deadline
                    .signed_duration_since(now)
                    .to_std()
                    .unwrap_or(Duration::ZERO)
            }
        };
        Ok(delay)
    }

    fn backoff(attempt: u8) -> Duration {
        Duration::from_millis(50u64.saturating_mul(1u64 << attempt.min(5)))
    }

    async fn wait_retry(
        context: &NodeContext,
        timeout: Duration,
        delay: Duration,
    ) -> Result<(), CoreError> {
        if delay >= timeout {
            return Err(Self::deadline_error());
        }
        tokio::select! {
            biased;
            () = context.cancellation.cancelled() => Err(Self::cancelled_error()),
            () = sleep(delay) => Ok(()),
        }
    }

    fn request_error() -> CoreError {
        CoreError::Blob {
            reason: "S3 request failed".into(),
        }
    }

    fn cancelled_error() -> CoreError {
        CoreError::Blob {
            reason: "S3 request was cancelled".into(),
        }
    }

    fn deadline_error() -> CoreError {
        CoreError::Blob {
            reason: "S3 request deadline elapsed".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use chrono::{DateTime, Utc};
    use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
    use reqwest::Method;
    use sha2::{Digest, Sha256};
    use url::Url;

    use super::S3Credentials;
    use super::{
        MAX_S3_MAX_RETRIES, S3AddressingStyle, S3Client, S3CredentialHandles, S3Options,
        S3ServerSideEncryption,
    };

    struct FixtureSecretResolver;

    impl SecretHandleResolver for FixtureSecretResolver {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            match handle {
                "test/access" => Ok(b"fixture-access".to_vec()),
                "test/secret" => Ok(b"fixture-secret".to_vec()),
                _ => Err(OperatorError::new(
                    "secret.not_found",
                    "unknown test handle",
                )),
            }
        }
    }

    fn client() -> S3Client {
        S3Client::new(
            S3Options::new(
                Url::parse("http://127.0.0.1:9000").expect("endpoint"),
                "us-east-1",
                "flektor-test",
            ),
            S3CredentialHandles {
                access_key: "test/access".into(),
                secret_key: "test/secret".into(),
            },
            Arc::new(FixtureSecretResolver),
        )
        .expect("client")
    }

    #[test]
    fn options_accept_local_http_and_default_limits() {
        // Arrange
        let options = S3Options::new(
            Url::parse("http://127.0.0.1:9000").expect("endpoint"),
            "us-east-1",
            "flektor-test",
        );

        // Act
        let result = options.validate();

        // Assert
        assert!(result.is_ok());
        assert_eq!(options.addressing, S3AddressingStyle::Path);
    }

    #[test]
    fn options_reject_remote_http() {
        // Arrange
        let options = S3Options::new(
            Url::parse("http://objects.example.test").expect("endpoint"),
            "us-east-1",
            "flektor-test",
        );

        // Act
        let result = options.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn options_reject_retries_above_the_supported_limit() {
        // Arrange
        let mut options = S3Options::new(
            Url::parse("https://objects.example.test").expect("endpoint"),
            "us-east-1",
            "flektor-test",
        );
        options.max_retries = MAX_S3_MAX_RETRIES + 1;

        // Act
        let result = options.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn retry_after_accepts_seconds_and_http_dates() {
        // Arrange
        let now = DateTime::parse_from_rfc3339("2015-10-21T07:27:55Z")
            .expect("current time")
            .with_timezone(&Utc);

        // Act
        let seconds = S3Client::retry_after_delay("5", now).expect("seconds");
        let date =
            S3Client::retry_after_delay("Wed, 21 Oct 2015 07:28:00 GMT", now).expect("HTTP date");

        // Assert
        assert_eq!(seconds, Duration::from_secs(5));
        assert_eq!(date, Duration::from_secs(5));
    }

    #[test]
    fn retry_after_http_date_in_the_past_returns_zero_delay() {
        // Arrange
        let now = DateTime::parse_from_rfc3339("2015-10-21T07:28:00Z")
            .expect("current time")
            .with_timezone(&Utc);

        // Act
        let delay =
            S3Client::retry_after_delay("Wed, 21 Oct 2015 07:27:55 GMT", now).expect("past date");

        // Assert
        assert_eq!(delay, Duration::ZERO);
    }

    #[test]
    fn object_operation_metric_values_are_closed() {
        // Arrange
        let methods = [
            Method::GET,
            Method::PUT,
            Method::HEAD,
            Method::DELETE,
            Method::POST,
            Method::from_bytes(b"PRIVATE-OBJECT-KEY").expect("custom method"),
        ];

        // Act
        let operations = methods.map(|method| S3Client::metric_operation(&method));

        // Assert
        assert_eq!(
            operations,
            ["get", "put", "head", "delete", "post", "other"]
        );
    }

    #[test]
    fn signed_headers_emit_sigv4_authorization_and_payload_hash() {
        // Arrange
        let client = client();
        let url = client
            .object_url("flektor/v1/blobs/abc", &[])
            .expect("object url");

        // Act
        let headers = client
            .signed_headers(
                &Method::PUT,
                &url,
                b"payload",
                &S3Credentials::new("fixture-access".into(), "fixture-secret".into(), None)
                    .expect("credentials"),
                None,
            )
            .expect("signed headers");

        // Assert
        assert!(
            headers["authorization"]
                .to_str()
                .expect("authorization header")
                .starts_with("AWS4-HMAC-SHA256 Credential=fixture-access/")
        );
        assert_eq!(
            headers["x-amz-content-sha256"],
            hex::encode(Sha256::digest(b"payload"))
        );
    }

    #[test]
    fn signed_headers_include_configured_object_encryption() {
        // Arrange
        let options = S3Options::new(
            Url::parse("https://objects.example.test").expect("endpoint"),
            "us-east-1",
            "flektor-test",
        )
        .with_server_side_encryption(S3ServerSideEncryption::Aes256);
        let client = S3Client::new(
            options,
            S3CredentialHandles {
                access_key: "test/access".into(),
                secret_key: "test/secret".into(),
            },
            Arc::new(FixtureSecretResolver),
        )
        .expect("encrypted client");
        let url = client
            .object_url("flektor/v1/archives/chunk", &[])
            .expect("object url");

        // Act
        let headers = client
            .signed_headers(
                &Method::POST,
                &url,
                b"",
                &S3Credentials::new("fixture-access".into(), "fixture-secret".into(), None)
                    .expect("credentials"),
                Some(S3ServerSideEncryption::Aes256),
            )
            .expect("signed headers");

        // Assert
        assert_eq!(headers["x-amz-server-side-encryption"], "AES256");
        assert!(
            headers["authorization"]
                .to_str()
                .expect("authorization header")
                .contains("x-amz-server-side-encryption")
        );
    }

    #[test]
    fn object_url_encodes_key_segments_and_uses_path_style_bucket() {
        // Arrange
        let client = client();

        // Act
        let url = client
            .object_url("folder/space key", &[])
            .expect("object url");

        // Assert
        assert_eq!(url.path(), "/flektor-test/folder/space%20key");
    }

    #[test]
    fn listing_xml_returns_all_bounded_keys_and_decodes_entities() {
        // Arrange
        let body = "<ListBucketResult><Contents><Key>folder/a&amp;b</Key></Contents><Contents><Key>folder/c&#x2F;d</Key></Contents></ListBucketResult>";

        // Act
        let keys = S3Client::xml_tag_values(body, "Key", "Contents").expect("keys");

        // Assert
        assert_eq!(keys, ["folder/a&b", "folder/c/d"]);
    }

    #[test]
    fn a_session_token_and_a_kms_key_are_sent_and_signed() {
        // Arrange
        let options = S3Options::new(
            Url::parse("https://s3.example.com").expect("url"),
            "us-east-1",
            "bucket",
        )
        .with_kms_key("arn:aws:kms:us-east-1:123456789012:key/flektor");
        let client = S3Client::new(
            options,
            S3CredentialHandles {
                access_key: "test/access".into(),
                secret_key: "test/secret".into(),
            },
            Arc::new(FixtureSecretResolver),
        )
        .expect("client");
        let url = Url::parse("https://s3.example.com/bucket/key").expect("url");
        let credentials = S3Credentials::new(
            "fixture-access".into(),
            "fixture-secret".into(),
            Some("fixture-session".into()),
        )
        .expect("credentials");

        // Act
        let headers = client
            .signed_headers(
                &Method::PUT,
                &url,
                b"payload",
                &credentials,
                Some(S3ServerSideEncryption::AwsKms),
            )
            .expect("signed headers");

        // Assert
        assert_eq!(headers["x-amz-security-token"], "fixture-session");
        assert!(headers["x-amz-security-token"].is_sensitive());
        assert_eq!(headers["x-amz-server-side-encryption"], "aws:kms");
        let authorization = headers["authorization"].to_str().expect("authorization");
        assert!(authorization.contains(
            "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token;\
x-amz-server-side-encryption;x-amz-server-side-encryption-aws-kms-key-id,"
        ));
    }
}
