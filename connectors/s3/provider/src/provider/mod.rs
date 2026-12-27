use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
use connector::internal::Operation as InternalOperation;
use std::collections::BTreeSet;
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use chrono::Utc;
use flektor_contracts::egress::{PinnedClientError, PinnedClientPool};
use flektor_contracts::{PinnedAddresses, PinnedAddressesError};
use flektor_plugin_sdk::{
    CAPABILITY_INVALID, CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_FAILED,
    CAPABILITY_PROVIDER_PROTOCOL, CAPABILITY_SCHEMA_INCOMPATIBLE, CAPABILITY_UNAUTHORIZED,
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityInvokerProvider,
    CapabilityProviderCatalog, CapabilityProviderIdentity, CapabilityRequirement, ConnectorError,
    ConnectorErrorKind, OperatorError, ProviderDescriptor, S3_TRANSFER_CAPABILITY,
    SecretHandleResolver, sha256_hex, sign_aws_sigv4,
};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Method};
use serde_json::{Map, Value, json};
use url::Url;

mod adapter;

use crate::provider_aws_s3::connector;
pub use crate::provider_aws_s3::connector::contract;

pub use adapter::package;
pub use contract::{S3Infrastructure, S3Operation, S3Request, S3Response};

#[async_trait]
pub trait S3Backend: Send + Sync {
    async fn execute(&self, request: S3TransferRequest<'_>) -> Result<Value, OperatorError>;
}

pub struct S3TransferRequest<'a> {
    pub operation: &'a str,
    pub bucket: &'a str,
    pub key: &'a str,
    pub region: &'a str,
    pub endpoint: Option<&'a str>,
    pub access_key_id: &'a str,
    pub secret_access_key: &'a str,
    pub pinned_addresses: &'a PinnedAddresses,
    pub body: Option<&'a [u8]>,
    /// Maximum number of bytes accepted for a downloaded object.
    pub max_bytes: usize,
    /// Per-request deadline in milliseconds.
    pub timeout_ms: u64,
}

pub struct AwsS3Provider {
    pinned_clients: PinnedClientPool,
    allowed: BTreeSet<String>,
    secrets: Arc<dyn SecretHandleResolver>,
    backend: Option<Arc<dyn S3Backend>>,
}

struct PinnedClientSession<'a> {
    pool: &'a PinnedClientPool,
    addresses: &'a PinnedAddresses,
}

impl PinnedClientSession<'_> {
    fn client_for_url(&self, url: &Url) -> Result<Client, OperatorError> {
        self.pool
            .client_for_url(url, self.addresses)
            .map_err(|error| Self::map_pool_error(&error))
    }

    fn map_pool_error(error: &PinnedClientError) -> OperatorError {
        match error {
            PinnedClientError::MissingPin | PinnedClientError::InvalidMetadata => {
                OperatorError::new(
                    "FLEKTOR.EGRESS.PIN_MISSING",
                    "authorized DNS addresses are missing or invalid",
                )
                .with_kind(ConnectorErrorKind::Policy)
            }
            _ => OperatorError::new(
                CAPABILITY_PROVIDER_FAILED,
                "pinned S3 client could not be prepared",
            )
            .with_kind(ConnectorErrorKind::Transient),
        }
    }

    fn map_metadata_error(_error: PinnedAddressesError) -> OperatorError {
        OperatorError::new(
            "FLEKTOR.EGRESS.PIN_MISSING",
            "authorized DNS addresses are missing or invalid",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }
}

impl AwsS3Provider {
    pub fn new(
        allowed: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, OperatorError> {
        let pinned_clients = PinnedClientPool::new(None)
            .map_err(|error| PinnedClientSession::map_pool_error(&error))?;
        Ok(Self {
            pinned_clients,
            allowed: allowed.into_iter().map(Into::into).collect(),
            secrets: Arc::new(DeniedSecrets),
            backend: None,
        })
    }

    pub fn with_secrets(mut self, secrets: Arc<dyn SecretHandleResolver>) -> Self {
        self.secrets = secrets;
        self
    }

    /// Reuses a host-managed pool for authorized S3 endpoint clients.
    pub fn with_pinned_pool(mut self, pool: PinnedClientPool) -> Self {
        self.pinned_clients = pool;
        self
    }

    pub fn with_backend(mut self, backend: Arc<dyn S3Backend>) -> Self {
        self.backend = Some(backend);
        self
    }

    pub fn descriptor(&self) -> Result<ProviderDescriptor, ConnectorError> {
        ProviderDescriptor::from_catalog(&capability_catalog()?)
    }

    pub fn into_capability_provider(self) -> Result<CapabilityInvokerProvider, ConnectorError> {
        CapabilityInvokerProvider::new(capability_catalog()?, Arc::new(self))
    }

    fn authorize(&self, capability: &str) -> Result<(), OperatorError> {
        if capability != S3_TRANSFER_CAPABILITY {
            return Err(OperatorError::capability_missing(capability));
        }
        if !self.allowed.contains(capability) {
            return Err(OperatorError::capability_unauthorized(capability));
        }
        Ok(())
    }

    async fn transfer(
        &self,
        input: Value,
        pinned_addresses: &PinnedAddresses,
        organization: Option<&str>,
    ) -> Result<Value, OperatorError> {
        let object = input.as_object().ok_or_else(|| {
            OperatorError::new(CAPABILITY_UNAUTHORIZED, "S3 request must be an object")
                .with_kind(ConnectorErrorKind::Validation)
        })?;
        let bucket = required_string(object, "bucket")?;
        let key = required_string(object, "key")?;
        let region = object
            .get("region")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .unwrap_or("us-east-1");
        let endpoint = object.get("endpoint").and_then(Value::as_str);
        let operation = if object.get("body").and_then(Value::as_str).is_some()
            || object.get("bodyBase64").and_then(Value::as_str).is_some()
        {
            InternalOperation::Put
        } else {
            InternalOperation::Get
        };
        let config: connector::S3Config =
            serde_json::from_value(input.clone()).map_err(|_error| {
                OperatorError::invalid(format!("S3 config: {error}", error = "<redacted>"))
            })?;
        let access_key_id = resolve_handle(
            required_string(object, "accessKeyId")?,
            self.secrets.as_ref(),
            organization,
        )?;
        let secret_access_key = resolve_handle(
            required_string(object, "secretAccessKey")?,
            self.secrets.as_ref(),
            organization,
        )?;
        config.validate(operation)?;
        let body = config.body_bytes()?;
        let operation = if body.is_some() { "put" } else { "get" };
        let url = object_url(bucket, key, region, endpoint)?;
        let clients = PinnedClientSession {
            pool: &self.pinned_clients,
            addresses: pinned_addresses,
        };
        let client = clients.client_for_url(&url)?;
        let request = S3TransferRequest {
            operation,
            bucket,
            key,
            region,
            endpoint,
            access_key_id: &access_key_id,
            secret_access_key: &secret_access_key,
            pinned_addresses,
            body: body.as_deref(),
            max_bytes: config.max_bytes,
            timeout_ms: config.timeout_ms,
        };
        if let Some(backend) = &self.backend {
            return backend.execute(request).await;
        }
        signed_transfer(&client, request).await
    }
}

fn capability_catalog() -> Result<CapabilityProviderCatalog, ConnectorError> {
    let document: Value = serde_json::from_str(include_str!(
        "../../../../../contracts/1.0.0/capability-descriptors.json"
    ))
    .map_err(|error| ConnectorError::InvalidManifest(error.to_string()))?;
    let capabilities = document["capabilities"]
        .as_array()
        .ok_or_else(|| {
            ConnectorError::InvalidManifest("capability catalog is missing capabilities".into())
        })?
        .iter()
        .filter(|descriptor| {
            descriptor
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| name == S3_TRANSFER_CAPABILITY)
        })
        .cloned()
        .map(serde_json::from_value)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ConnectorError::InvalidManifest(error.to_string()))?;
    Ok(CapabilityProviderCatalog {
        protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
        contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        provider: CapabilityProviderIdentity {
            id: "flektor-provider-aws-s3".into(),
            version: env!("CARGO_PKG_VERSION").into(),
        },
        capabilities,
    })
}

#[async_trait]
impl S3Infrastructure for AwsS3Provider {
    async fn transfer(
        &self,
        operation: S3Operation,
        request: S3Request,
    ) -> Result<S3Response, OperatorError> {
        let mut input = request.to_capability_input();
        let object = input.as_object_mut().ok_or_else(|| {
            OperatorError::new(CAPABILITY_UNAUTHORIZED, "S3 request must be an object")
                .with_kind(ConnectorErrorKind::Validation)
        })?;
        match operation {
            S3Operation::Get => {
                object.remove("body");
                object.remove("bodyBase64");
            }
            S3Operation::Put => {
                if !object.contains_key("body") && !object.contains_key("bodyBase64") {
                    return Err(OperatorError::new(
                        CAPABILITY_SCHEMA_INCOMPATIBLE,
                        "S3 put requests require a body",
                    )
                    .with_kind(ConnectorErrorKind::Validation));
                }
            }
        }
        let output =
            AwsS3Provider::transfer(self, input, &PinnedAddresses::default(), None).await?;
        S3Response::from_capability_output(output)
    }
}

struct DeniedSecrets;

impl SecretHandleResolver for DeniedSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::capability_unauthorized(handle))
    }
}

fn required_string<'a>(
    object: &'a Map<String, Value>,
    field: &str,
) -> Result<&'a str, OperatorError> {
    object
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            OperatorError::new(CAPABILITY_UNAUTHORIZED, format!("S3 {field} is required"))
                .with_kind(ConnectorErrorKind::Validation)
        })
}

fn resolve_handle(
    reference: &str,
    secrets: &dyn SecretHandleResolver,
    organization: Option<&str>,
) -> Result<String, OperatorError> {
    let Some(handle) = reference.strip_prefix("@secret.") else {
        return Err(OperatorError::new(
            CAPABILITY_SCHEMA_INCOMPATIBLE,
            "S3 credentials must be secret handles",
        )
        .with_kind(ConnectorErrorKind::Validation));
    };
    if handle.is_empty() {
        return Err(OperatorError::new(
            CAPABILITY_SCHEMA_INCOMPATIBLE,
            "S3 credentials must be secret handles",
        )
        .with_kind(ConnectorErrorKind::Validation));
    }
    let organization = organization
        .filter(|organization| !organization.is_empty())
        .ok_or_else(|| OperatorError::capability_unauthorized("secret handle"))?;
    String::from_utf8(secrets.resolve_for_organization(organization, handle)?).map_err(|_| {
        OperatorError::new(CAPABILITY_PROVIDER_FAILED, "secret is not UTF-8")
            .with_kind(ConnectorErrorKind::Validation)
    })
}

fn object_url(
    bucket: &str,
    key: &str,
    region: &str,
    endpoint: Option<&str>,
) -> Result<Url, OperatorError> {
    let raw = match endpoint {
        Some(endpoint) if !endpoint.is_empty() => {
            let base = endpoint.trim_end_matches('/');
            format!("{base}/{bucket}/{key}")
        }
        _ => format!("https://{bucket}.s3.{region}.amazonaws.com/{key}"),
    };
    Url::parse(&raw).map_err(|error| {
        OperatorError::new(
            CAPABILITY_UNAUTHORIZED,
            format!("S3 endpoint is invalid: {error}"),
        )
        .with_kind(ConnectorErrorKind::Validation)
    })
}

async fn signed_transfer(
    client: &Client,
    request: S3TransferRequest<'_>,
) -> Result<Value, OperatorError> {
    let url = object_url(
        request.bucket,
        request.key,
        request.region,
        request.endpoint,
    )?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(OperatorError::new(
            CAPABILITY_UNAUTHORIZED,
            "only http and https S3 endpoints are allowed",
        )
        .with_kind(ConnectorErrorKind::Policy));
    }
    let method = if request.operation == "put" {
        Method::PUT
    } else {
        Method::GET
    };
    let payload = request.body.unwrap_or_default();
    let headers = sigv4_headers(
        &method,
        &url,
        request.region,
        request.access_key_id,
        request.secret_access_key,
        payload,
    )?;
    let mut builder = client
        .request(method, url)
        .headers(headers)
        .timeout(Duration::from_millis(request.timeout_ms));
    if request.operation == "put" {
        builder = builder.body(payload.to_vec());
    }
    let response = builder.send().await.map_err(provider_failed)?;
    if !response.status().is_success() {
        return Err(OperatorError::capability_provider_failed(format!(
            "S3 status {}",
            "<redacted>"
        )));
    }
    if request.operation == "put" {
        return Ok(json!({
            "uri": format!("s3://{}/{}", request.bucket, request.key),
            "bytes": payload.len(),
            "digest": format!("sha256:{}", sha256_hex(payload))
        }));
    }
    if response
        .content_length()
        .is_some_and(|length| length > request.max_bytes as u64)
    {
        return Err(download_too_large());
    }
    let mut response = response;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(provider_failed)? {
        // Check before extending so unknown-length and misleading-length responses never
        // materialize more than the configured download ceiling.
        if bytes.len().saturating_add(chunk.len()) > request.max_bytes {
            return Err(download_too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    let mut output = json!({
        "uri": format!("s3://{}/{}", request.bucket, request.key),
        "bodyBase64": EngineGeneralPurposeSTANDARD.encode(&bytes),
        "bytes": bytes.len(),
        "contentType": Value::Null
    });
    if let Ok(body) = StrFromUtf8(&bytes) {
        output["body"] = Value::String(body.to_owned());
    }
    Ok(output)
}

fn download_too_large() -> OperatorError {
    OperatorError::new("FLEKTOR.S3.PAYLOAD_TOO_LARGE", "S3 object exceeds maxBytes")
}

fn sigv4_headers(
    method: &Method,
    url: &Url,
    region: &str,
    access_key_id: &str,
    secret_access_key: &str,
    payload: &[u8],
) -> Result<HeaderMap, OperatorError> {
    let amz_date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let host = match url.port() {
        Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
        None => url.host_str().unwrap_or_default().to_owned(),
    };
    let canonical_uri = if url.path().is_empty() {
        "/"
    } else {
        url.path()
    };
    let canonical_query = url.query().unwrap_or("");
    let signature = sign_aws_sigv4(
        method.as_str(),
        &host,
        canonical_uri,
        canonical_query,
        region,
        "s3",
        access_key_id,
        secret_access_key,
        payload,
        &amz_date,
    )
    .map_err(|_| OperatorError::capability_provider_failed("request signing failed"))?;
    let mut headers = HeaderMap::new();
    headers.insert(
        HeaderName::from_static("x-amz-date"),
        HeaderValue::from_str(&signature.amz_date)
            .map_err(|_| OperatorError::capability_provider_failed("request signing failed"))?,
    );
    headers.insert(
        HeaderName::from_static("x-amz-content-sha256"),
        HeaderValue::from_str(&signature.payload_hash)
            .map_err(|_| OperatorError::capability_provider_failed("request signing failed"))?,
    );
    headers.insert(
        HeaderName::from_static("authorization"),
        HeaderValue::from_str(&signature.authorization).map_err(|_| {
            OperatorError::capability_provider_failed("authorization header is invalid")
        })?,
    );
    Ok(headers)
}

fn provider_failed(error: reqwest::Error) -> OperatorError {
    OperatorError::capability_provider_failed(error.without_url().to_string())
}

#[async_trait]
impl CapabilityInvoker for AwsS3Provider {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.authorize(capability)?;
        self.transfer(input, &PinnedAddresses::default(), None)
            .await
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        self.authorize(&request.capability)?;
        let pinned_addresses = PinnedAddresses::from_metadata(&request.context.metadata)
            .map_err(PinnedClientSession::map_metadata_error)?;
        let organization = request
            .context
            .metadata
            .get("organizationId")
            .and_then(Value::as_str);
        self.transfer(request.input, &pinned_addresses, organization)
            .await
    }

    async fn invoke_required(
        &self,
        requirement: &CapabilityRequirement,
        input: Value,
    ) -> Result<Value, OperatorError> {
        requirement
            .validate()
            .map_err(|error| OperatorError::new(CAPABILITY_INVALID, error.to_string()))?;
        requirement.validate_catalog_digest()?;
        self.invoke(&requirement.name, input).await
    }
}

#[cfg(test)]
mod tests {

    use super::download_too_large;
    use crate::provider_aws_s3::provider::contract::{S3Infrastructure, S3Operation, S3Request};
    use crate::provider_aws_s3::provider::{AwsS3Provider, S3Backend, S3TransferRequest};
    use async_trait::async_trait;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
    use std::sync::Mutex as SyncMutex;
    use tokio::io::AsyncReadExt as IoAsyncReadExt;
    use tokio::io::AsyncWriteExt as IoAsyncWriteExt;
    use tokio::net::TcpListener as NetTcpListener;

    use flektor_plugin_sdk::{
        CAPABILITY_INVALID, CAPABILITY_MISSING, CAPABILITY_PROVIDER_FAILED,
        CAPABILITY_REQUEST_SCHEMA_DIGEST, CAPABILITY_RESPONSE_SCHEMA_DIGEST,
        CAPABILITY_SCHEMA_INCOMPATIBLE, CAPABILITY_UNAUTHORIZED, CapabilityInvocationContext,
        CapabilityInvocationRequest, CapabilityInvoker, CapabilityRequirement, OperatorError,
        S3_TRANSFER_CAPABILITY, SecretHandleResolver,
    };

    #[test]
    fn oversized_object_error_uses_the_catalogued_code() {
        assert_eq!(download_too_large().code, "FLEKTOR.S3.PAYLOAD_TOO_LARGE");
    }
    use flektor_contracts::PINNED_ADDRESSES_METADATA_KEY;
    use flektor_plugin_sdk::{CapabilityProvider, HTTP_REQUEST_CAPABILITY};

    use serde_json::{Map, Value, json};

    use std::collections::BTreeMap;
    use std::net::IpAddr;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio::spawn;
    use tokio::sync::oneshot;
    use tokio::time::timeout;
    use url::Url;

    struct Secrets;

    impl SecretHandleResolver for Secrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            Ok(format!("resolved:{handle}").into_bytes())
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

    struct RecordingBackend {
        last_access: SyncMutex<Option<String>>,
        last_limits: SyncMutex<Option<(usize, u64)>>,
    }

    async fn one_response(response: &'static [u8]) -> String {
        let listener = NetTcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buffer = vec![0_u8; 2048];
            let _ = IoAsyncReadExt::read(&mut stream, &mut buffer).await;
            IoAsyncWriteExt::write_all(&mut stream, response)
                .await
                .expect("write response");
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn s3_provider_connects_only_to_the_authorized_dns_address() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let server = spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut request = [0_u8; 2048];
            let _ = stream.read(&mut request).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .expect("response");
        });
        let mut pins = Map::new();
        pins.insert(
            format!("s3-pin.test:{}", address.port()),
            json!([address.ip().to_string()]),
        );
        let context = CapabilityInvocationContext {
            metadata: [
                (PINNED_ADDRESSES_METADATA_KEY.into(), Value::Object(pins)),
                ("organizationId".into(), Value::String("test-org".into())),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));
        let input = get_input(
            &format!("http://s3-pin.test:{}", address.port()),
            128,
            1_000,
        );

        // Act
        let output = provider
            .invoke_with_context(CapabilityInvocationRequest {
                capability: S3_TRANSFER_CAPABILITY.into(),
                operation: "transfer".into(),
                descriptor_digest: String::new(),
                request_schema_digest: String::new(),
                response_schema_digest: String::new(),
                input,
                context,
            })
            .await
            .expect("pinned transfer");
        server.await.expect("server");

        // Assert
        assert_eq!(output["uri"], "s3://bucket/object.txt");
    }

    #[tokio::test]
    async fn s3_provider_fails_closed_when_dns_pin_is_missing() {
        // Arrange
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));
        let input = get_input("http://missing-s3-pin.test", 128, 1_000);

        // Act
        let error = provider
            .invoke_with_context(scoped_invocation(input))
            .await
            .expect_err("missing pin");

        // Assert
        assert_eq!(error.code, "FLEKTOR.EGRESS.PIN_MISSING");
    }

    fn get_input(endpoint: &str, max_bytes: usize, timeout_ms: u64) -> Value {
        json!({
            "bucket": "bucket",
            "key": "object.txt",
            "endpoint": endpoint,
            "accessKeyId": "@secret.ACCESS",
            "secretAccessKey": "@secret.SECRET",
            "maxBytes": max_bytes,
            "timeoutMs": timeout_ms
        })
    }

    fn scoped_invocation(input: Value) -> CapabilityInvocationRequest {
        let mut metadata =
            BTreeMap::from([("organizationId".into(), Value::String("test-org".into()))]);
        if let Some(endpoint) = input.get("endpoint").and_then(Value::as_str)
            && let Ok(endpoint) = Url::parse(endpoint)
            && let Some(host) = endpoint.host_str()
            && let Ok(address) = host.parse::<IpAddr>()
            && let Some(port) = endpoint.port_or_known_default()
        {
            let mut pins = Map::new();
            pins.insert(format!("{host}:{port}"), json!([address.to_string()]));
            metadata.insert(PINNED_ADDRESSES_METADATA_KEY.into(), Value::Object(pins));
        }
        CapabilityInvocationRequest {
            capability: S3_TRANSFER_CAPABILITY.into(),
            operation: "transfer".into(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input,
            context: CapabilityInvocationContext {
                metadata,
                ..Default::default()
            },
        }
    }

    #[async_trait]
    impl S3Backend for RecordingBackend {
        async fn execute(&self, request: S3TransferRequest<'_>) -> Result<Value, OperatorError> {
            *self.last_access.lock().expect("lock") = Some(request.access_key_id.to_owned());
            *self.last_limits.lock().expect("lock") = Some((request.max_bytes, request.timeout_ms));
            Ok(json!({
                "uri": format!("s3://{}/{}", request.bucket, request.key),
                "body": "payload",
                "bytes": 7,
                "contentType": "text/plain"
            }))
        }
    }

    #[tokio::test]
    async fn missing_and_unauthorized_are_distinct() {
        // Arrange
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY]).expect("provider");
        let denied = AwsS3Provider::new(Vec::<String>::new()).expect("denied");

        // Act
        let missing = provider
            .invoke(HTTP_REQUEST_CAPABILITY, json!({}))
            .await
            .expect_err("missing");
        let unauthorized = denied
            .invoke(S3_TRANSFER_CAPABILITY, json!({}))
            .await
            .expect_err("unauthorized");

        // Assert
        assert_eq!(missing.code, CAPABILITY_MISSING);
        assert_eq!(unauthorized.code, CAPABILITY_UNAUTHORIZED);
    }

    #[test]
    fn descriptor_exposes_the_s3_capability_contract() {
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY]).expect("provider");

        let descriptor = provider.descriptor().expect("descriptor");

        assert_eq!(descriptor.provider.id, "flektor-provider-aws-s3");
        assert_eq!(descriptor.connector_package_id, "flektor-s3");
        assert_eq!(descriptor.capability_names, vec![S3_TRANSFER_CAPABILITY]);
        assert_eq!(descriptor.supported_limits.max_payload_bytes, 16_777_216);
    }

    #[tokio::test]
    async fn schema_mismatch_is_rejected_before_io() {
        // Arrange
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY]).expect("provider");
        let requirement = CapabilityRequirement::new(
            S3_TRANSFER_CAPABILITY,
            CAPABILITY_REQUEST_SCHEMA_DIGEST,
            CAPABILITY_RESPONSE_SCHEMA_DIGEST,
        );

        // Act
        let error = provider
            .invoke_required(&requirement, json!({}))
            .await
            .expect_err("schema");

        // Assert
        assert_eq!(error.code, CAPABILITY_SCHEMA_INCOMPATIBLE);
    }

    #[tokio::test]
    async fn secret_handles_are_resolved_only_inside_the_provider() {
        // Arrange
        let backend = Arc::new(RecordingBackend {
            last_access: SyncMutex::new(None),
            last_limits: SyncMutex::new(None),
        });
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets))
            .with_backend(backend.clone());

        // Act
        let output = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "endpoint": "http://127.0.0.1:9000",
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET",
                "maxBytes": 48,
                "timeoutMs": 45000
            })))
            .await
            .expect("transfer");

        // Assert
        assert_eq!(output["uri"], "s3://bucket/object.txt");
        assert_eq!(
            backend.last_access.lock().expect("lock").as_deref(),
            Some("resolved:ACCESS")
        );
        assert_eq!(
            *backend.last_limits.lock().expect("lock"),
            Some((48, 45_000))
        );
    }

    #[tokio::test]
    async fn resolved_secret_values_are_rejected() {
        // Arrange
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));

        // Act
        let error = provider
            .invoke(
                S3_TRANSFER_CAPABILITY,
                json!({
                    "bucket": "bucket",
                    "key": "object.txt",
                    "accessKeyId": "AKIAEXAMPLE",
                    "secretAccessKey": "secret"
                }),
            )
            .await
            .expect_err("resolved");
        let empty = provider
            .invoke(
                S3_TRANSFER_CAPABILITY,
                json!({
                    "bucket": "bucket",
                    "key": "object.txt",
                    "accessKeyId": "@secret.",
                    "secretAccessKey": "@secret.SECRET"
                }),
            )
            .await
            .expect_err("empty");

        // Assert
        assert_eq!(error.code, CAPABILITY_SCHEMA_INCOMPATIBLE);
        assert_eq!(empty.code, CAPABILITY_SCHEMA_INCOMPATIBLE);
    }

    #[tokio::test]
    async fn transfer_rejects_non_objects_missing_fields_and_denied_secrets() {
        // Arrange
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY]).expect("provider");

        // Act
        let not_object = provider
            .invoke(S3_TRANSFER_CAPABILITY, json!("bucket"))
            .await
            .expect_err("object");
        let missing = provider
            .invoke(
                S3_TRANSFER_CAPABILITY,
                json!({
                    "bucket": "",
                    "key": "object.txt",
                    "accessKeyId": "@secret.ACCESS",
                    "secretAccessKey": "@secret.SECRET"
                }),
            )
            .await
            .expect_err("bucket");
        let denied = provider
            .invoke(
                S3_TRANSFER_CAPABILITY,
                json!({
                    "bucket": "bucket",
                    "key": "object.txt",
                    "endpoint": "http://127.0.0.1:9000",
                    "accessKeyId": "@secret.ACCESS",
                    "secretAccessKey": "@secret.SECRET"
                }),
            )
            .await
            .expect_err("denied");

        // Assert
        assert_eq!(not_object.code, CAPABILITY_UNAUTHORIZED);
        assert_eq!(missing.code, CAPABILITY_UNAUTHORIZED);
        assert_eq!(denied.code, CAPABILITY_UNAUTHORIZED);
    }

    #[tokio::test]
    async fn secret_bytes_must_be_utf8() {
        // Arrange
        struct Binary;
        impl SecretHandleResolver for Binary {
            fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
                Ok(vec![0xff, 0xfe])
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
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Binary));

        // Act
        let error = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET"
            })))
            .await
            .expect_err("utf8");

        // Assert
        assert_eq!(error.code, CAPABILITY_PROVIDER_FAILED);
    }

    #[tokio::test]
    async fn backend_put_uses_resolved_body_and_default_region() {
        // Arrange
        let backend = Arc::new(RecordingBackend {
            last_access: SyncMutex::new(None),
            last_limits: SyncMutex::new(None),
        });
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets))
            .with_backend(backend);
        // Act
        let output = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "endpoint": "http://127.0.0.1:9000",
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET",
                "body": "payload"
            })))
            .await
            .expect("put");

        // Assert
        assert_eq!(output["uri"], "s3://bucket/object.txt");
        assert_eq!(output["bytes"], 7);
    }

    #[tokio::test]
    async fn oversized_put_is_rejected_before_backend_io() {
        let backend = Arc::new(RecordingBackend {
            last_access: SyncMutex::new(None),
            last_limits: SyncMutex::new(None),
        });
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets))
            .with_backend(backend.clone());

        let error = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "endpoint": "http://127.0.0.1:9000",
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET",
                "body": "payload",
                "maxBytes": 6
            })))
            .await
            .expect_err("PUT body exceeds maxBytes");

        assert_eq!(error.code, "FLEKTOR.S3.PAYLOAD_TOO_LARGE");
        assert!(backend.last_limits.lock().expect("lock").is_none());
    }

    #[tokio::test]
    async fn typed_s3_port_requires_organization_context_for_secret_handles() {
        let backend = Arc::new(RecordingBackend {
            last_access: SyncMutex::new(None),
            last_limits: SyncMutex::new(None),
        });
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets))
            .with_backend(backend.clone());
        let request = S3Request {
            bucket: "bucket".into(),
            key: "object.txt".into(),
            region: Some("us-east-1".into()),
            endpoint: Some("http://127.0.0.1:9000".into()),
            access_key_id: "@secret.ACCESS".into(),
            secret_access_key: "@secret.SECRET".into(),
            body: Some("payload".into()),
            body_base64: None,
            timeout_ms: 1_000,
            max_bytes: 64,
        };

        let error =
            <AwsS3Provider as S3Infrastructure>::transfer(&provider, S3Operation::Put, request)
                .await
                .expect_err("typed S3 port has no organization scope");

        assert_eq!(error.code, CAPABILITY_UNAUTHORIZED);
        assert!(backend.last_limits.lock().expect("lock").is_none());
    }

    #[test]
    fn capability_provider_registration_uses_the_s3_catalog() {
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY]).expect("provider");

        let registered = provider
            .into_capability_provider()
            .expect("capability provider");

        assert_eq!(registered.catalog().provider.id, "flektor-provider-aws-s3");
    }

    #[tokio::test]
    async fn signed_get_and_put_use_a_custom_endpoint() {
        // Arrange
        let listener = NetTcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.expect("accept");
                let mut buffer = vec![0_u8; 4096];
                let _ = IoAsyncReadExt::read(&mut stream, &mut buffer).await;
                let is_put = buffer.starts_with(b"PUT ");
                let body = if is_put { "" } else { "hello" };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = IoAsyncWriteExt::write_all(&mut stream, response.as_bytes()).await;
            }
        });
        let endpoint = format!("http://{addr}");
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));

        // Act
        let put = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "region": "eu-west-1",
                "endpoint": endpoint,
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET",
                "body": "payload"
            })))
            .await
            .expect("put");
        let get = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "endpoint": endpoint,
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET"
            })))
            .await
            .expect("get");

        // Assert
        assert_eq!(put["uri"], "s3://bucket/object.txt");
        assert_eq!(put["bytes"], 7);
        assert_eq!(get["body"], "hello");
        assert_eq!(get["bytes"], 5);
    }

    #[tokio::test]
    async fn signed_transfer_rejects_invalid_endpoints_and_http_errors() {
        // Arrange
        let listener = NetTcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buffer = vec![0_u8; 1024];
            let _ = IoAsyncReadExt::read(&mut stream, &mut buffer).await;
            let response =
                "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = IoAsyncWriteExt::write_all(&mut stream, response.as_bytes()).await;
        });
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));

        // Act
        let invalid = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "endpoint": "://bad",
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET"
            })))
            .await
            .expect_err("url");
        let policy = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "endpoint": "ftp://127.0.0.1/root",
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET"
            })))
            .await
            .expect_err("ftp");
        let forbidden = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "endpoint": format!("http://{addr}"),
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET"
            })))
            .await
            .expect_err("forbidden");
        let unreachable = provider
            .invoke_with_context(scoped_invocation(json!({
                "bucket": "bucket",
                "key": "object.txt",
                "endpoint": "http://127.0.0.1:1",
                "accessKeyId": "@secret.ACCESS",
                "secretAccessKey": "@secret.SECRET"
            })))
            .await
            .expect_err("network");

        // Assert
        assert_eq!(invalid.code, CAPABILITY_UNAUTHORIZED);
        assert_eq!(policy.code, CAPABILITY_UNAUTHORIZED);
        assert_eq!(forbidden.code, CAPABILITY_PROVIDER_FAILED);
        assert_eq!(unreachable.code, CAPABILITY_PROVIDER_FAILED);
    }

    #[tokio::test]
    async fn get_accepts_body_exactly_at_limit_and_rejects_oversized_content_length_early() {
        let endpoint =
            one_response(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello")
                .await;
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));
        let accepted = provider
            .invoke_with_context(scoped_invocation(get_input(&endpoint, 5, 1_000)))
            .await
            .expect("exact limit");
        assert_eq!(accepted["body"], "hello");
        assert_eq!(accepted["bodyBase64"], "aGVsbG8=");
        assert_eq!(accepted["bytes"], 5);

        // The server advertises a larger body and intentionally sends no body.
        // A rejection proves the Content-Length check happens before body reads.
        let endpoint =
            one_response(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\n")
                .await;
        let error = provider
            .invoke_with_context(scoped_invocation(get_input(&endpoint, 5, 1_000)))
            .await
            .expect_err("oversized content length");
        assert_eq!(error.code, "FLEKTOR.S3.PAYLOAD_TOO_LARGE");
    }

    #[tokio::test]
    async fn get_preserves_non_utf8_object_bytes_as_base64() {
        let original = [0x00, 0xff, 0x80];
        let endpoint = one_response(
            b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\n\x00\xff\x80",
        )
        .await;
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));

        let output = provider
            .invoke_with_context(scoped_invocation(get_input(&endpoint, 3, 1_000)))
            .await
            .expect("binary object");

        assert_eq!(output["bodyBase64"], "AP+A");
        assert!(output.get("body").is_none());
        assert_eq!(output["bytes"], 3);
        assert_eq!(
            EngineGeneralPurposeSTANDARD
                .decode(output["bodyBase64"].as_str().expect("base64 response"))
                .expect("valid base64 response"),
            original
        );
    }

    #[tokio::test]
    async fn get_rejects_oversized_chunked_body_during_streaming() {
        let endpoint = one_response(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n",
        )
        .await;
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));

        let error = provider
            .invoke_with_context(scoped_invocation(get_input(&endpoint, 5, 1_000)))
            .await
            .expect_err("oversized chunked body");

        assert_eq!(error.code, "FLEKTOR.S3.PAYLOAD_TOO_LARGE");
    }

    #[tokio::test]
    async fn signed_get_uses_the_configured_timeout_below_and_above_thirty_seconds() {
        // Arrange
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));
        let listener = NetTcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let mut pins = Map::new();
        pins.insert(
            format!("s3-pin.test:{}", addr.port()),
            json!([addr.ip().to_string()]),
        );
        let context = CapabilityInvocationContext {
            metadata: BTreeMap::from([
                (PINNED_ADDRESSES_METADATA_KEY.into(), Value::Object(pins)),
                ("organizationId".into(), Value::String("test-org".into())),
            ]),
            ..Default::default()
        };
        let (request_seen_tx, request_seen_rx) = oneshot::channel();
        let (release_response_tx, release_response_rx) = oneshot::channel();
        let short_server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buffer = vec![0_u8; 2048];
            let _ = IoAsyncReadExt::read(&mut stream, &mut buffer).await;
            request_seen_tx.send(()).expect("notify request received");
            release_response_rx.await.expect("release delayed response");
            let _ = IoAsyncWriteExt::write_all(
                &mut stream,
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
            )
            .await;
        });
        // Act
        let mut short_request = tokio::spawn({
            async move {
                provider
                    .invoke_with_context(CapabilityInvocationRequest {
                        capability: S3_TRANSFER_CAPABILITY.into(),
                        operation: "transfer".into(),
                        descriptor_digest: String::new(),
                        request_schema_digest: String::new(),
                        response_schema_digest: String::new(),
                        input: get_input(&format!("http://s3-pin.test:{}", addr.port()), 8, 100),
                        context,
                    })
                    .await
            }
        });
        tokio::select! {
            result = &mut short_request => {
                panic!("short request finished before reaching the fixture: {result:?}");
            }
            result = request_seen_rx => {
                result.expect("short request reached fixture");
            }
        }

        let short_error = timeout(Duration::from_secs(5), short_request)
            .await
            .expect("short request reaches its configured deadline")
            .expect("short request task")
            .expect_err("short timeout");
        release_response_tx
            .send(())
            .expect("release short response");
        short_server.await.expect("short response server");

        let listener = NetTcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let mut pins = Map::new();
        pins.insert(
            format!("s3-pin.test:{}", addr.port()),
            json!([addr.ip().to_string()]),
        );
        let context = CapabilityInvocationContext {
            metadata: BTreeMap::from([
                (PINNED_ADDRESSES_METADATA_KEY.into(), Value::Object(pins)),
                ("organizationId".into(), Value::String("test-org".into())),
            ]),
            ..Default::default()
        };
        let (request_seen_tx, request_seen_rx) = oneshot::channel();
        let (release_response_tx, release_response_rx) = oneshot::channel();
        let long_server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buffer = vec![0_u8; 2048];
            let _ = IoAsyncReadExt::read(&mut stream, &mut buffer).await;
            request_seen_tx.send(()).expect("notify request received");
            release_response_rx.await.expect("release delayed response");
            let _ = IoAsyncWriteExt::write_all(
                &mut stream,
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
            )
            .await;
        });
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("provider")
            .with_secrets(Arc::new(Secrets));
        let mut long_request = tokio::spawn({
            async move {
                provider
                    .invoke_with_context(CapabilityInvocationRequest {
                        capability: S3_TRANSFER_CAPABILITY.into(),
                        operation: "transfer".into(),
                        descriptor_digest: String::new(),
                        request_schema_digest: String::new(),
                        response_schema_digest: String::new(),
                        input: get_input(&format!("http://s3-pin.test:{}", addr.port()), 8, 31_000),
                        context,
                    })
                    .await
            }
        });
        tokio::select! {
            result = &mut long_request => {
                panic!("long request finished before reaching the fixture: {result:?}");
            }
            result = request_seen_rx => {
                result.expect("long request reached fixture");
            }
        }
        let still_pending = timeout(Duration::from_secs(30), &mut long_request).await;
        assert!(still_pending.is_err());
        release_response_tx.send(()).expect("release long response");
        let output = long_request
            .await
            .expect("long request task")
            .expect("configured timeout exceeds 30 seconds");
        long_server.await.expect("long response server");

        // Assert
        assert_eq!(short_error.code, CAPABILITY_PROVIDER_FAILED);
        assert_eq!(output["body"], "ok");
    }

    #[tokio::test]
    async fn invoke_required_rejects_invalid_capability_names() {
        // Arrange
        let provider = AwsS3Provider::new([S3_TRANSFER_CAPABILITY]).expect("provider");
        let requirement =
            CapabilityRequirement::new("not-a-capability", "sha256:dead", "sha256:beef");

        // Act
        let error = provider
            .invoke_required(&requirement, json!({}))
            .await
            .expect_err("invalid");

        // Assert
        assert_eq!(error.code, CAPABILITY_INVALID);
    }
}
