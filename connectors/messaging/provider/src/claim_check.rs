use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::str::from_utf8;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use flektor_contracts::ports::{EgressAuthorizer, EgressRequest};
use flektor_contracts::tls::initialize_tls_provider as FlektorInitializeTlsProvider;
use flektor_plugin_sdk::{
    ConnectorErrorKind, OperatorError, SecretHandle, SecretHandleResolver, sha256_hex,
    sign_aws_sigv4,
};
use futures::stream;
use reqwest::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderValue};
use reqwest::redirect::Policy as RedirectPolicy;
use reqwest::{Body, Client, Method, Response};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;
use zeroize::Zeroizing;

const FLEKTOR_ENVELOPE_FIELD: &str = "flektor.claimCheck.v1";
#[cfg(feature = "messaging-sqs")]
const AWS_POINTER_TYPE: &str = "software.amazon.payloadoffloading.PayloadS3Pointer";
#[cfg(feature = "messaging-sqs")]
const AWS_EXTENDED_SIZE_ATTRIBUTE: &str = "ExtendedPayloadSize";
#[cfg(feature = "messaging-sqs")]
const AWS_LEGACY_SIZE_ATTRIBUTE: &str = "SQSLargePayloadSize";
#[cfg(feature = "messaging-sqs")]
const AWS_SIZE_ATTRIBUTE_TYPE: &str = "Number";
const DEFAULT_MAX_RESOLVED_BYTES: usize = 16 * 1024 * 1024;
pub(super) const MAX_CLAIM_CHECK_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct ClaimCheckConfig {
    pub(super) threshold_bytes: usize,
    pub(super) store: ClaimCheckStoreConfig,
    #[serde(default = "default_max_resolved_bytes")]
    pub(super) max_resolved_bytes: usize,
    #[serde(default)]
    pub(super) format: ClaimCheckFormat,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct ClaimCheckStoreConfig {
    pub(super) bucket: String,
    pub(super) key_prefix: String,
    #[serde(default)]
    pub(super) endpoint: Option<String>,
    pub(super) region: String,
    pub(super) aws_credentials: AwsCredentials,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct AwsCredentials {
    pub(super) access_key_id_handle: String,
    pub(super) secret_access_key_handle: String,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) enum ClaimCheckFormat {
    #[default]
    Flektor,
    AwsExtendedClient,
}

fn default_max_resolved_bytes() -> usize {
    DEFAULT_MAX_RESOLVED_BYTES
}

impl ClaimCheckConfig {
    pub(super) fn validate(&self, max_transport_bytes: usize, sqs: bool) -> bool {
        self.threshold_bytes > 0
            && self.threshold_bytes < max_transport_bytes
            && self.max_resolved_bytes > 0
            && self.max_resolved_bytes <= MAX_CLAIM_CHECK_BYTES
            && (sqs || self.format == ClaimCheckFormat::Flektor)
            && self.store.validate()
    }
}

impl ClaimCheckStoreConfig {
    fn validate(&self) -> bool {
        let prefix_parts = self.key_prefix.split('/').collect::<Vec<_>>();
        if self.bucket.is_empty()
            || self.bucket.len() > 63
            || !self.bucket.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'-')
            })
            || self.key_prefix.is_empty()
            || self.key_prefix.len() > 512
            || self.key_prefix.starts_with('/')
            || self.key_prefix.ends_with('/')
            || prefix_parts
                .iter()
                .any(|part| part.is_empty() || *part == "." || *part == "..")
            || self.region.is_empty()
            || self.region.len() > 64
            || !self
                .region
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            || SecretHandle::parse(&self.aws_credentials.access_key_id_handle).is_err()
            || SecretHandle::parse(&self.aws_credentials.secret_access_key_handle).is_err()
        {
            return false;
        }
        let Some(endpoint) = &self.endpoint else {
            return true;
        };
        let Ok(endpoint) = Url::parse(endpoint) else {
            return false;
        };
        let Some(host) = endpoint.host_str() else {
            return false;
        };
        let loopback = host == "localhost"
            || host
                .parse::<IpAddr>()
                .is_ok_and(|address| address.is_loopback());
        matches!(endpoint.scheme(), "http" | "https")
            && (endpoint.scheme() == "https" || loopback)
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.query().is_none()
            && endpoint.fragment().is_none()
    }
}

pub(super) async fn upload_payload(
    config: &ClaimCheckConfig,
    destination: &str,
    payload: Vec<u8>,
    secrets: &dyn SecretHandleResolver,
    egress: &Arc<dyn EgressAuthorizer>,
) -> Result<ObjectReference, OperatorError> {
    let key = object_key(config, destination)?;
    let reference = ObjectReference::for_payload(
        config.store.bucket.clone(),
        key.clone(),
        &payload,
        "application/octet-stream".into(),
    )
    .map_err(|_| claim_check_upload_error())?;
    let response = signed_request(config, &key, Method::PUT, payload, secrets, egress).await?;
    if !response.status().is_success() {
        return Err(claim_check_upload_error());
    }
    Ok(reference)
}

pub(super) async fn prepare_flektor_payload(
    config: &ClaimCheckConfig,
    destination: &str,
    payload: Vec<u8>,
    secrets: &dyn SecretHandleResolver,
    egress: &Arc<dyn EgressAuthorizer>,
) -> Result<(Vec<u8>, bool), OperatorError> {
    if payload.len() <= config.threshold_bytes {
        return Ok((payload, false));
    }
    let reference = upload_payload(config, destination, payload, secrets, egress).await?;
    let encoded = encode_flektor(&reference).map_err(|_| claim_check_upload_error())?;
    Ok((encoded, true))
}

pub(super) async fn resolve_flektor_payload(
    config: &ClaimCheckConfig,
    destination: &str,
    reference: &ObjectReference,
    secrets: &dyn SecretHandleResolver,
    egress: &Arc<dyn EgressAuthorizer>,
) -> Result<Vec<u8>, OperatorError> {
    reference
        .validate()
        .map_err(|_| claim_check_unresolved_error())?;
    validate_object_location(config, destination, &reference.bucket, &reference.key)?;
    let expected_size =
        usize::try_from(reference.size_bytes).map_err(|_| claim_check_too_large_error())?;
    if expected_size > config.max_resolved_bytes {
        return Err(claim_check_too_large_error());
    }
    let bytes = download_payload(config, &reference.key, expected_size, secrets, egress).await?;
    reference
        .verify_payload(&bytes)
        .map_err(|_| claim_check_digest_error())?;
    Ok(bytes)
}

#[cfg(feature = "messaging-sqs")]
pub(super) async fn resolve_aws_payload(
    config: &ClaimCheckConfig,
    destination: &str,
    bucket: &str,
    key: &str,
    expected_size: u64,
    secrets: &dyn SecretHandleResolver,
    egress: &Arc<dyn EgressAuthorizer>,
) -> Result<Vec<u8>, OperatorError> {
    validate_object_location(config, destination, bucket, key)?;
    let expected_size =
        usize::try_from(expected_size).map_err(|_| claim_check_too_large_error())?;
    if expected_size > config.max_resolved_bytes {
        return Err(claim_check_too_large_error());
    }
    download_payload(config, key, expected_size, secrets, egress).await
}

fn object_key(config: &ClaimCheckConfig, destination: &str) -> Result<String, OperatorError> {
    if destination.trim().is_empty() || destination.len() > 512 || destination.contains('\0') {
        return Err(claim_check_upload_error());
    }
    Ok(format!(
        "{}/{}/{}",
        config.store.key_prefix,
        destination,
        uuid::Uuid::new_v4().simple()
    ))
}

fn validate_object_location(
    config: &ClaimCheckConfig,
    destination: &str,
    bucket: &str,
    key: &str,
) -> Result<(), OperatorError> {
    let prefix = format!("{}/{}/", config.store.key_prefix, destination);
    if bucket != config.store.bucket || !key.starts_with(&prefix) || key.len() > 1024 {
        return Err(claim_check_unresolved_error());
    }
    Ok(())
}

async fn download_payload(
    config: &ClaimCheckConfig,
    key: &str,
    expected_size: usize,
    secrets: &dyn SecretHandleResolver,
    egress: &Arc<dyn EgressAuthorizer>,
) -> Result<Vec<u8>, OperatorError> {
    let head = signed_request(config, key, Method::HEAD, Vec::new(), secrets, egress)
        .await
        .map_err(|_| claim_check_unresolved_error())?;
    if !head.status().is_success() {
        return Err(claim_check_unresolved_error());
    }
    if declared_content_length(&head)
        .is_some_and(|length| length > config.max_resolved_bytes as u64)
    {
        return Err(claim_check_too_large_error());
    }
    if declared_content_length(&head).is_some_and(|length| length != expected_size as u64) {
        return Err(claim_check_digest_error());
    }
    drop(head);
    let mut response = signed_request(config, key, Method::GET, Vec::new(), secrets, egress)
        .await
        .map_err(|_| claim_check_unresolved_error())?;
    if !response.status().is_success() {
        return Err(claim_check_unresolved_error());
    }
    if response
        .content_length()
        .is_some_and(|length| length > config.max_resolved_bytes as u64)
    {
        return Err(claim_check_too_large_error());
    }
    let mut bytes = Vec::with_capacity(expected_size.min(config.max_resolved_bytes));
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| claim_check_unresolved_error())?
    {
        let next_size = bytes.len().saturating_add(chunk.len());
        if next_size > config.max_resolved_bytes {
            return Err(claim_check_too_large_error());
        }
        if next_size > expected_size {
            return Err(claim_check_digest_error());
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != expected_size {
        return Err(claim_check_digest_error());
    }
    Ok(bytes)
}

async fn signed_request(
    config: &ClaimCheckConfig,
    key: &str,
    method: Method,
    body: Vec<u8>,
    secrets: &dyn SecretHandleResolver,
    egress: &Arc<dyn EgressAuthorizer>,
) -> Result<Response, OperatorError> {
    FlektorInitializeTlsProvider().map_err(|_| claim_check_upload_error())?;
    let url = object_url(&config.store, key).map_err(|_| claim_check_upload_error())?;
    let authorized = egress
        .snapshot_for_invocation()
        .unwrap_or_else(|| Arc::clone(egress));
    let authorization = authorized
        .authorize(EgressRequest::new(url.clone(), method.as_str()))
        .await
        .map_err(|_| claim_check_upload_error())?;
    let host = url.host_str().ok_or_else(claim_check_upload_error)?;
    let port = url
        .port_or_known_default()
        .ok_or_else(claim_check_upload_error)?;
    let addresses = authorization
        .addresses()
        .iter()
        .map(|address| SocketAddr::new(*address, port))
        .collect::<Vec<_>>();
    if addresses.is_empty() {
        return Err(claim_check_upload_error());
    }
    let host_header = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let access_key =
        resolve_credential(&config.store.aws_credentials.access_key_id_handle, secrets)?;
    let secret_key = resolve_credential(
        &config.store.aws_credentials.secret_access_key_handle,
        secrets,
    )?;
    let date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let payload = if method == Method::PUT {
        body.as_slice()
    } else {
        &[]
    };
    let signature = sign_aws_sigv4(
        method.as_str(),
        &host_header,
        url.path(),
        url.query().unwrap_or(""),
        &config.store.region,
        "s3",
        &access_key,
        &secret_key,
        payload,
        &date,
    )
    .map_err(|_| claim_check_upload_error())?;
    let mut headers = HeaderMap::new();
    headers.insert(
        "host",
        HeaderValue::from_str(&host_header).map_err(|_| claim_check_upload_error())?,
    );
    headers.insert(
        "x-amz-date",
        HeaderValue::from_str(&signature.amz_date).map_err(|_| claim_check_upload_error())?,
    );
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(&signature.payload_hash).map_err(|_| claim_check_upload_error())?,
    );
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&signature.authorization).map_err(|_| claim_check_upload_error())?,
    );
    if method == Method::PUT {
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        headers.insert(
            CONTENT_LENGTH,
            HeaderValue::from_str(&body.len().to_string())
                .map_err(|_| claim_check_upload_error())?,
        );
    }
    let client = Client::builder()
        .resolve_to_addrs(host, &addresses)
        .redirect(RedirectPolicy::none())
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|_| claim_check_upload_error())?;
    let mut request = client.request(method.clone(), url).headers(headers);
    if method == Method::PUT {
        let body_stream = stream::unfold((body, 0_usize), |(body, offset)| async move {
            if offset >= body.len() {
                return None;
            }
            let end = offset.saturating_add(64 * 1024).min(body.len());
            let chunk = body[offset..end].to_vec();
            Some((Ok::<_, Infallible>(chunk), (body, end)))
        });
        request = request.body(Body::wrap_stream(body_stream));
    }
    request.send().await.map_err(|_| claim_check_upload_error())
}

fn resolve_credential(
    handle: &str,
    secrets: &dyn SecretHandleResolver,
) -> Result<Zeroizing<String>, OperatorError> {
    let bytes = Zeroizing::new(SecretHandle::parse(handle)?.resolve(secrets)?);
    let text = from_utf8(bytes.as_slice()).map_err(|_| claim_check_upload_error())?;
    Ok(Zeroizing::new(text.to_owned()))
}

fn declared_content_length(response: &Response) -> Option<u64> {
    response
        .headers()
        .get(CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

fn object_url(store: &ClaimCheckStoreConfig, key: &str) -> Result<Url, ()> {
    let mut url = match &store.endpoint {
        Some(endpoint) => Url::parse(endpoint).map_err(|_| ())?,
        None => Url::parse(&format!(
            "https://{}.s3.{}.amazonaws.com/",
            store.bucket, store.region
        ))
        .map_err(|_| ())?,
    };
    let custom_endpoint = store.endpoint.is_some();
    let mut segments = url.path_segments_mut().map_err(|_| ())?;
    segments.pop_if_empty();
    if custom_endpoint {
        segments.push(&store.bucket);
    }
    for segment in key.split('/') {
        segments.push(segment);
    }
    drop(segments);
    Ok(url)
}

fn claim_check_upload_error() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.MESSAGING.CLAIM_CHECK_UPLOAD",
        "the S3-compatible object store could not upload the message payload",
    )
    .with_kind(ConnectorErrorKind::Transient)
}

pub(super) fn claim_check_publish_after_upload(_error: OperatorError) -> OperatorError {
    OperatorError::new(
        "FLEKTOR.MESSAGING.CLAIM_CHECK_PUBLISH_AFTER_UPLOAD",
        "the payload was uploaded but the broker did not confirm publication",
    )
    .with_kind(ConnectorErrorKind::Conflict)
}

pub(super) fn claim_check_unresolved_error() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.MESSAGING.CLAIM_CHECK_UNRESOLVED",
        "the referenced message payload could not be retrieved",
    )
    .with_kind(ConnectorErrorKind::Transient)
}

fn claim_check_digest_error() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.MESSAGING.CLAIM_CHECK_DIGEST",
        "the retrieved message payload does not match its declared size or digest",
    )
    .with_kind(ConnectorErrorKind::Integrity)
}

pub(super) fn claim_check_too_large_error() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.MESSAGING.CLAIM_CHECK_TOO_LARGE",
        "the referenced message payload exceeds the configured resolution limit",
    )
    .with_kind(ConnectorErrorKind::Validation)
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct ObjectReference {
    pub(crate) bucket: String,
    pub(crate) key: String,
    pub(crate) size_bytes: u64,
    pub(crate) sha256: String,
    pub(crate) content_type: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum EnvelopeError {
    InvalidEnvelope,
    InvalidReference,
    DigestMismatch,
}

#[cfg(feature = "messaging-sqs")]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AwsExtendedSizeAttribute {
    pub(crate) name: &'static str,
    pub(crate) data_type: &'static str,
    pub(crate) value: String,
}

#[derive(Serialize)]
struct FlektorEnvelope<'a> {
    #[serde(rename = "flektor.claimCheck.v1")]
    reference: &'a ObjectReference,
}

#[cfg(feature = "messaging-sqs")]
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct AwsS3Pointer {
    s3_bucket_name: String,
    s3_key: String,
}

impl ObjectReference {
    pub(crate) fn for_payload(
        bucket: String,
        key: String,
        payload: &[u8],
        content_type: String,
    ) -> Result<Self, EnvelopeError> {
        let reference = Self {
            bucket,
            key,
            size_bytes: payload.len() as u64,
            sha256: sha256_hex(payload),
            content_type,
        };
        reference.validate()?;
        Ok(reference)
    }

    pub(crate) fn validate(&self) -> Result<(), EnvelopeError> {
        let valid_digest = self.sha256.len() == 64
            && self
                .sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
        if self.bucket.is_empty()
            || self.key.is_empty()
            || !valid_digest
            || self.content_type.is_empty()
        {
            return Err(EnvelopeError::InvalidReference);
        }
        Ok(())
    }

    pub(crate) fn verify_payload(&self, payload: &[u8]) -> Result<(), EnvelopeError> {
        self.validate()?;
        if self.size_bytes != payload.len() as u64 || self.sha256 != sha256_hex(payload) {
            return Err(EnvelopeError::DigestMismatch);
        }
        Ok(())
    }
}

pub(crate) fn encode_flektor(reference: &ObjectReference) -> Result<Vec<u8>, EnvelopeError> {
    reference.validate()?;
    serde_json::to_vec(&FlektorEnvelope { reference }).map_err(|_| EnvelopeError::InvalidEnvelope)
}

pub(crate) fn decode_flektor(bytes: &[u8]) -> Result<Option<ObjectReference>, EnvelopeError> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| EnvelopeError::InvalidEnvelope)?;
    let Some(value) = value
        .as_object()
        .and_then(|object| object.get(FLEKTOR_ENVELOPE_FIELD))
    else {
        return Ok(None);
    };
    let reference: ObjectReference =
        serde_json::from_value(value.clone()).map_err(|_| EnvelopeError::InvalidEnvelope)?;
    reference.validate()?;
    Ok(Some(reference))
}

pub(super) fn has_flektor_envelope(bytes: &[u8]) -> bool {
    serde_json::from_slice::<Value>(bytes)
        .ok()
        .and_then(|value| {
            value
                .as_object()
                .map(|object| object.contains_key(FLEKTOR_ENVELOPE_FIELD))
        })
        .unwrap_or(false)
}

#[cfg(feature = "messaging-sqs")]
pub(crate) fn encode_aws_extended_client_pointer(
    bucket: &str,
    key: &str,
) -> Result<Vec<u8>, EnvelopeError> {
    if bucket.is_empty() || key.is_empty() {
        return Err(EnvelopeError::InvalidReference);
    }
    serde_json::to_vec(&(
        AWS_POINTER_TYPE,
        AwsS3Pointer {
            s3_bucket_name: bucket.to_owned(),
            s3_key: key.to_owned(),
        },
    ))
    .map_err(|_| EnvelopeError::InvalidEnvelope)
}

#[cfg(feature = "messaging-sqs")]
pub(crate) fn decode_aws_extended_client_pointer(
    bytes: &[u8],
) -> Result<Option<(String, String)>, EnvelopeError> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| EnvelopeError::InvalidEnvelope)?;
    let Some(parts) = value.as_array() else {
        return Ok(None);
    };
    if parts.len() != 2 || parts[0].as_str() != Some(AWS_POINTER_TYPE) {
        return Ok(None);
    }
    let pointer: AwsS3Pointer =
        serde_json::from_value(parts[1].clone()).map_err(|_| EnvelopeError::InvalidEnvelope)?;
    if pointer.s3_bucket_name.is_empty() || pointer.s3_key.is_empty() {
        return Err(EnvelopeError::InvalidReference);
    }
    Ok(Some((pointer.s3_bucket_name, pointer.s3_key)))
}

#[cfg(feature = "messaging-sqs")]
pub(crate) fn aws_extended_size_attribute(size_bytes: u64) -> AwsExtendedSizeAttribute {
    AwsExtendedSizeAttribute {
        name: AWS_EXTENDED_SIZE_ATTRIBUTE,
        data_type: AWS_SIZE_ATTRIBUTE_TYPE,
        value: size_bytes.to_string(),
    }
}

#[cfg(feature = "messaging-sqs")]
pub(crate) fn decode_aws_extended_size_attribute(
    name: &str,
    data_type: &str,
    value: &str,
) -> Result<Option<u64>, EnvelopeError> {
    if name != AWS_EXTENDED_SIZE_ATTRIBUTE && name != AWS_LEGACY_SIZE_ATTRIBUTE {
        return Ok(None);
    }
    if data_type != AWS_SIZE_ATTRIBUTE_TYPE {
        return Err(EnvelopeError::InvalidEnvelope);
    }
    value
        .parse::<u64>()
        .map(Some)
        .map_err(|_| EnvelopeError::InvalidEnvelope)
}

#[cfg(test)]
mod tests {
    use std::fs::read_to_string as fs_read_to_string;
    use std::io::{Read, Write};
    use std::net::{IpAddr, Ipv4Addr, TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::str::from_utf8;
    use std::sync::{Arc, Mutex};
    use std::thread;

    use async_trait::async_trait;
    use flektor_contracts::ports::{
        EgressAuthorizer, EgressError, EgressPolicy, EgressResolver, OriginRule,
        PolicyEgressAuthorizer,
    };
    use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
    use serde_json::{
        Value as JsonValue, from_slice as json_from_slice, from_str as json_from_str,
    };

    #[cfg(feature = "messaging-sqs")]
    use super::{
        AwsExtendedSizeAttribute, aws_extended_size_attribute, decode_aws_extended_client_pointer,
        decode_aws_extended_size_attribute, encode_aws_extended_client_pointer,
    };
    use super::{
        ClaimCheckConfig, EnvelopeError, ObjectReference, decode_flektor, encode_flektor,
        resolve_flektor_payload, upload_payload,
    };

    struct LocalResolver;

    #[async_trait]
    impl EgressResolver for LocalResolver {
        async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        }
    }

    struct TestSecrets;

    impl SecretHandleResolver for TestSecrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            Ok(match handle {
                "@secret.ACCESS" => b"test-access".to_vec(),
                "@secret.SECRET" => b"test-secret".to_vec(),
                _ => Vec::new(),
            })
        }
    }

    fn read_http_request(stream: &mut TcpStream) -> (String, String, Vec<u8>) {
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 4096];
        let mut expected = None;
        let mut header_end = None;
        loop {
            let read = stream.read(&mut chunk).expect("read request");
            assert_ne!(read, 0, "request ended before headers and body");
            bytes.extend_from_slice(&chunk[..read]);
            if header_end.is_none()
                && let Some(position) = bytes.windows(4).position(|part| part == b"\r\n\r\n")
            {
                header_end = Some(position + 4);
                let headers = String::from_utf8_lossy(&bytes[..position]);
                expected = Some(
                    headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().expect("content length"))
                        })
                        .unwrap_or(0),
                );
            }
            if let (Some(header_end), Some(expected)) = (header_end, expected)
                && bytes.len() >= header_end + expected
            {
                break;
            }
        }
        let header_end = header_end.expect("request headers");
        let headers = String::from_utf8_lossy(&bytes[..header_end - 4]).to_ascii_lowercase();
        let request_line = headers.lines().next().expect("request line");
        let method = request_line
            .split_whitespace()
            .next()
            .expect("method")
            .to_ascii_uppercase();
        let authorization = headers
            .lines()
            .find(|line| line.starts_with("authorization:"))
            .expect("signed request")
            .to_owned();
        (method, authorization, bytes[header_end..].to_vec())
    }

    #[test]
    fn flektor_claim_check_envelope_round_trips_and_verifies_payload_digest() {
        // Arrange
        let payload = b"decision payload";
        let reference = ObjectReference::for_payload(
            "workflow-objects".into(),
            "events/1234".into(),
            payload,
            "application/json".into(),
        )
        .expect("valid object reference");

        // Act
        let encoded = encode_flektor(&reference).expect("encoded envelope");
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let fixture = fs_read_to_string(
            manifest_dir
                .join("../../../contracts/1.0.0/fixtures/messaging-claim-check-envelope.json"),
        )
        .expect("claim-check envelope fixture");
        let decoded = decode_flektor(&encoded)
            .expect("decoded envelope")
            .expect("claim-check reference");

        // Assert
        assert_eq!(
            json_from_slice::<JsonValue>(&encoded).expect("encoded claim-check JSON"),
            json_from_str::<JsonValue>(&fixture).expect("fixture JSON")
        );
        assert_eq!(decoded, reference);
        decoded.verify_payload(payload).expect("matching payload");
        assert_eq!(
            decode_flektor(br#"{"other":"value"}"#).expect("ordinary JSON"),
            None
        );
    }

    #[test]
    fn flektor_claim_check_rejects_payload_size_or_digest_mismatch() {
        // Arrange
        let reference = ObjectReference::for_payload(
            "workflow-objects".into(),
            "events/1234".into(),
            b"decision payload",
            "application/json".into(),
        )
        .expect("valid object reference");

        // Act
        let error = reference
            .verify_payload(b"different payload")
            .expect_err("mismatched bytes");

        // Assert
        assert_eq!(error, EnvelopeError::DigestMismatch);
    }

    #[test]
    fn flektor_claim_check_rejects_malformed_reference_metadata() {
        // Arrange
        let malformed = br#"{"flektor.claimCheck.v1":{"bucket":"b","key":"k","sizeBytes":0,"sha256":"bad","contentType":"application/json"}}"#;

        // Act
        let error = decode_flektor(malformed).expect_err("invalid reference metadata");

        // Assert
        assert_eq!(error, EnvelopeError::InvalidReference);
    }

    #[test]
    fn flektor_claim_check_accepts_an_empty_object_with_its_digest() {
        // Arrange
        let reference = ObjectReference::for_payload(
            "workflow-objects".into(),
            "events/empty".into(),
            b"",
            "application/octet-stream".into(),
        )
        .expect("empty object reference");

        // Act
        let encoded = encode_flektor(&reference).expect("encoded envelope");
        let decoded = decode_flektor(&encoded)
            .expect("decoded envelope")
            .expect("claim-check reference");

        // Assert
        assert_eq!(decoded.size_bytes, 0);
        decoded.verify_payload(b"").expect("matching empty payload");
    }

    #[cfg(feature = "messaging-sqs")]
    #[test]
    fn aws_extended_client_pointer_matches_the_documented_fixture() {
        // Arrange
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let fixture =
            fs_read_to_string(manifest_dir.join("tests/fixtures/aws-extended-client-pointer.json"))
                .expect("AWS pointer fixture");
        let expected = json_from_str::<serde_json::Value>(&fixture).expect("JSON fixture");

        // Act
        let encoded =
            encode_aws_extended_client_pointer("extended-client-bucket", "xxxx-xxxxx-xxxxx-xxxxxx")
                .expect("encoded pointer");
        let actual = json_from_str::<serde_json::Value>(from_utf8(&encoded).expect("UTF-8 JSON"))
            .expect("pointer JSON");

        // Assert
        assert_eq!(actual, expected);
        assert_eq!(
            decode_aws_extended_client_pointer(&encoded).expect("decoded pointer"),
            Some((
                "extended-client-bucket".into(),
                "xxxx-xxxxx-xxxxx-xxxxxx".into()
            ))
        );
    }

    #[cfg(feature = "messaging-sqs")]
    #[test]
    fn aws_extended_client_pointer_decoder_ignores_other_formats() {
        // Arrange
        let other_pointer = br#"["another.Pointer",{"s3BucketName":"bucket","s3Key":"key"}]"#;

        // Act
        let decoded = decode_aws_extended_client_pointer(other_pointer)
            .expect("unrecognized pointer is not a parse failure");

        // Assert
        assert_eq!(decoded, None);
    }

    #[cfg(feature = "messaging-sqs")]
    #[test]
    fn aws_extended_size_attribute_uses_number_and_original_utf8_byte_length() {
        // Arrange
        let payload = "ñ";

        // Act
        let attribute = aws_extended_size_attribute(payload.len() as u64);

        // Assert
        assert_eq!(
            attribute,
            AwsExtendedSizeAttribute {
                name: "ExtendedPayloadSize",
                data_type: "Number",
                value: "2".into(),
            }
        );
    }

    #[cfg(feature = "messaging-sqs")]
    #[test]
    fn aws_extended_size_decoder_accepts_current_and_legacy_names() {
        // Arrange
        let current = decode_aws_extended_size_attribute("ExtendedPayloadSize", "Number", "128")
            .expect("current extended-client attribute");
        let legacy = decode_aws_extended_size_attribute("SQSLargePayloadSize", "Number", "128")
            .expect("legacy extended-client attribute");

        // Assert
        assert_eq!(current, Some(128));
        assert_eq!(legacy, current);
    }

    #[cfg(feature = "messaging-sqs")]
    #[test]
    fn aws_extended_size_decoder_rejects_invalid_reserved_attributes() {
        // Arrange
        let wrong_type = decode_aws_extended_size_attribute("ExtendedPayloadSize", "String", "128");
        let invalid_number =
            decode_aws_extended_size_attribute("ExtendedPayloadSize", "Number", "-1");

        // Assert
        assert_eq!(wrong_type, Err(EnvelopeError::InvalidEnvelope));
        assert_eq!(invalid_number, Err(EnvelopeError::InvalidEnvelope));
    }

    #[test]
    fn claim_check_configuration_enforces_transport_format_and_secret_handles() {
        let config: ClaimCheckConfig = serde_json::from_value(serde_json::json!({
            "thresholdBytes": 1024,
            "maxResolvedBytes": 8192,
            "format": "awsExtendedClient",
            "store": {
                "bucket": "decision-objects",
                "keyPrefix": "claim-check",
                "endpoint": "http://localhost:9000",
                "region": "us-east-1",
                "awsCredentials": {
                    "accessKeyIdHandle": "@secret.ACCESS",
                    "secretAccessKeyHandle": "@secret.SECRET"
                }
            }
        }))
        .expect("claim-check config");

        assert!(config.validate(4096, true));
        assert!(!config.validate(4096, false));
        assert!(!config.validate(1024, true));
    }

    #[tokio::test]
    async fn s3_compatible_put_head_and_get_use_pinned_sigv4_and_verify_digest() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("local object store");
        let port = listener.local_addr().expect("listener address").port();
        let stored = Arc::new(Mutex::new(Vec::new()));
        let server_stored = Arc::clone(&stored);
        let server = thread::spawn(move || {
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().expect("accept request");
                let (method, authorization, body) = read_http_request(&mut stream);
                assert!(authorization.contains("aws4-hmac-sha256"));
                let response_body = match method.as_str() {
                    "PUT" => {
                        *server_stored.lock().expect("stored payload") = body;
                        Vec::new()
                    }
                    "HEAD" => Vec::new(),
                    "GET" => server_stored.lock().expect("stored payload").clone(),
                    other => panic!("unexpected request method {other}"),
                };
                let stored_size = server_stored.lock().expect("stored payload").len();
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {stored_size}\r\nConnection: close\r\n\r\n"
                );
                stream
                    .write_all(head.as_bytes())
                    .expect("write response headers");
                if method != "HEAD" {
                    stream
                        .write_all(&response_body)
                        .expect("write response body");
                }
            }
        });
        let mut policy = EgressPolicy {
            allow_private_networks: true,
            ..EgressPolicy::default()
        };
        policy
            .allowed_origins
            .insert(OriginRule::new("http", "localhost", Some(port)));
        let egress: Arc<dyn EgressAuthorizer> =
            Arc::new(PolicyEgressAuthorizer::new(policy, LocalResolver));
        let config: ClaimCheckConfig = serde_json::from_value(serde_json::json!({
            "thresholdBytes": 1,
            "maxResolvedBytes": 1024,
            "store": {
                "bucket": "decision-objects",
                "keyPrefix": "claim-check",
                "endpoint": format!("http://localhost:{port}"),
                "region": "us-east-1",
                "awsCredentials": {
                    "accessKeyIdHandle": "@secret.ACCESS",
                    "secretAccessKeyHandle": "@secret.SECRET"
                }
            }
        }))
        .expect("claim-check config");
        let payload = b"large decision result".to_vec();

        let reference = upload_payload(
            &config,
            "orders.created",
            payload.clone(),
            &TestSecrets,
            &egress,
        )
        .await
        .expect("upload payload");
        let fetched =
            resolve_flektor_payload(&config, "orders.created", &reference, &TestSecrets, &egress)
                .await
                .expect("resolve payload");

        server.join().expect("object store server");
        assert_eq!(fetched, payload);
        assert_eq!(*stored.lock().expect("stored payload"), payload);
    }
}
