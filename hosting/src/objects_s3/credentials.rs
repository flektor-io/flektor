//! Sources of the credentials that sign S3 requests.
//!
//! [`S3Client`](super::S3Client) asks its provider for credentials before every attempt, so a
//! temporary credential that the provider renews reaches the next request without a restart.

use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::tls;
use flektor_plugin_sdk::SecretHandleResolver;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::redirect::Policy;
use reqwest::{Client, RequestBuilder};
use serde::Deserialize;
use tokio::fs::read_to_string;
use tokio::sync::Mutex;
use url::form_urlencoded::Serializer;
use url::{Host, Url};
use zeroize::Zeroizing;

use super::client::S3CredentialHandles;

/// The time before expiry at which a temporary credential is renewed.
const RENEWAL_WINDOW: TimeDelta = TimeDelta::minutes(5);
const ENDPOINT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_TOKEN_BYTES: usize = 32 * 1024;
/// The link-local addresses of the ECS task and EKS Pod Identity credential agents.
const AGENT_HOSTS: [&str; 3] = ["169.254.170.2", "169.254.170.23", "fd00:ec2::23"];

/// One set of credentials. Every value is zeroized when it is dropped.
#[derive(Clone)]
pub struct S3Credentials {
    pub(super) access_key: Zeroizing<String>,
    pub(super) secret_key: Zeroizing<String>,
    pub(super) session_token: Option<Zeroizing<String>>,
}

impl S3Credentials {
    /// Creates credentials. A temporary credential also has a session token.
    pub fn new(
        access_key: String,
        secret_key: String,
        session_token: Option<String>,
    ) -> Result<Self, CoreError> {
        let credentials = Self {
            access_key: Zeroizing::new(access_key),
            secret_key: Zeroizing::new(secret_key),
            session_token: session_token.map(Zeroizing::new),
        };
        if credentials.access_key.is_empty()
            || credentials.secret_key.is_empty()
            || credentials
                .session_token
                .as_ref()
                .is_some_and(|token| token.is_empty())
        {
            return Err(Self::unavailable());
        }
        Ok(credentials)
    }

    fn unavailable() -> CoreError {
        CoreError::Blob {
            reason: "S3 credential handle could not be resolved".into(),
        }
    }
}

impl Debug for S3Credentials {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("S3Credentials")
            .finish_non_exhaustive()
    }
}

/// Supplies the credentials of each request.
#[async_trait]
pub trait S3CredentialProvider: Send + Sync {
    /// Returns credentials that are valid now.
    async fn credentials(&self) -> Result<S3Credentials, CoreError>;
}

/// Reads access keys, and the session token of a temporary key, from secret handles.
pub struct S3SecretHandleCredentials {
    handles: S3CredentialHandles,
    session_token: Option<String>,
    resolver: Arc<dyn SecretHandleResolver>,
}

impl S3SecretHandleCredentials {
    /// Creates the provider. The resolver is read again on every request.
    pub fn new(handles: S3CredentialHandles, resolver: Arc<dyn SecretHandleResolver>) -> Self {
        Self {
            handles,
            session_token: None,
            resolver,
        }
    }

    /// Adds the handle of the session token that a temporary access key requires.
    #[must_use]
    pub fn with_session_token(mut self, handle: impl Into<String>) -> Self {
        self.session_token = Some(handle.into());
        self
    }

    fn resolve(&self, handle: &str) -> Result<String, CoreError> {
        let bytes = self
            .resolver
            .resolve(handle)
            .map_err(|_| S3Credentials::unavailable())?;
        String::from_utf8(bytes).map_err(|_| S3Credentials::unavailable())
    }
}

#[async_trait]
impl S3CredentialProvider for S3SecretHandleCredentials {
    async fn credentials(&self) -> Result<S3Credentials, CoreError> {
        S3Credentials::new(
            self.resolve(&self.handles.access_key)?,
            self.resolve(&self.handles.secret_key)?,
            self.session_token
                .as_deref()
                .map(|handle| self.resolve(handle))
                .transpose()?,
        )
    }
}

/// Where a temporary credential comes from.
#[derive(Clone, Debug, PartialEq, Eq)]
enum TemporarySource {
    /// `AssumeRoleWithWebIdentity`, which IAM roles for service accounts use.
    WebIdentity {
        sts_endpoint: Url,
        role_arn: String,
        session_name: String,
        token_file: PathBuf,
    },
    /// The credential agent of EKS Pod Identity and ECS tasks.
    Container {
        endpoint: Url,
        token_file: Option<PathBuf>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ContainerResponse {
    access_key_id: String,
    secret_access_key: String,
    token: String,
    expiration: DateTime<Utc>,
}

/// Renews temporary credentials of a cloud identity before they expire.
///
/// A renewal that fails keeps the previous credential for as long as it is valid.
pub struct S3WorkloadIdentityCredentials {
    source: TemporarySource,
    http: Client,
    cached: Mutex<Option<(S3Credentials, DateTime<Utc>)>>,
}

impl S3WorkloadIdentityCredentials {
    /// Creates the provider of IAM roles for service accounts.
    ///
    /// `token_file` is the projected service account token. It is read again on every renewal.
    pub fn web_identity(
        sts_endpoint: Url,
        role_arn: impl Into<String>,
        session_name: impl Into<String>,
        token_file: impl Into<PathBuf>,
    ) -> Result<Self, CoreError> {
        Self::require_endpoint(&sts_endpoint, false)?;
        let role_arn = role_arn.into();
        if role_arn.trim().is_empty() {
            return Err(Self::invalid_source());
        }
        Self::new(TemporarySource::WebIdentity {
            sts_endpoint,
            role_arn,
            session_name: session_name.into(),
            token_file: token_file.into(),
        })
    }

    /// Creates the provider of EKS Pod Identity and ECS task roles.
    pub fn container(endpoint: Url, token_file: Option<PathBuf>) -> Result<Self, CoreError> {
        Self::require_endpoint(&endpoint, true)?;
        Self::new(TemporarySource::Container {
            endpoint,
            token_file,
        })
    }

    fn new(source: TemporarySource) -> Result<Self, CoreError> {
        tls::initialize_tls_provider().map_err(|_| Self::renewal_error())?;
        let http = Client::builder()
            .redirect(Policy::none())
            .timeout(ENDPOINT_TIMEOUT)
            .build()
            .map_err(|_| Self::renewal_error())?;
        Ok(Self {
            source,
            http,
            cached: Mutex::new(None),
        })
    }

    /// Credential endpoints require TLS. Loopback and, for the agents, their link-local addresses
    /// are the exceptions, because the request never leaves the machine.
    fn require_endpoint(endpoint: &Url, agent: bool) -> Result<(), CoreError> {
        let host = match endpoint.host() {
            Some(Host::Domain(domain)) => domain.to_owned(),
            Some(Host::Ipv4(address)) => address.to_string(),
            Some(Host::Ipv6(address)) => address.to_string(),
            None => return Err(Self::invalid_source()),
        };
        let local = matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1")
            || (agent && AGENT_HOSTS.contains(&host.as_str()));
        if endpoint.scheme() == "https" || (endpoint.scheme() == "http" && local) {
            return Ok(());
        }
        Err(Self::invalid_source())
    }

    async fn renew(&self) -> Result<(S3Credentials, DateTime<Utc>), CoreError> {
        match &self.source {
            TemporarySource::WebIdentity {
                sts_endpoint,
                role_arn,
                session_name,
                token_file,
            } => {
                let token = Self::read_token(token_file).await?;
                let form = Serializer::new(String::new())
                    .append_pair("Action", "AssumeRoleWithWebIdentity")
                    .append_pair("Version", "2011-06-15")
                    .append_pair("RoleArn", role_arn)
                    .append_pair("RoleSessionName", session_name)
                    .append_pair("WebIdentityToken", &token)
                    .finish();
                let request = self
                    .http
                    .post(sts_endpoint.clone())
                    .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(form);
                let body = Self::send(request).await?;
                let value = |tag: &str| Self::xml_value(&body, tag).ok_or_else(Self::renewal_error);
                let expiration = DateTime::parse_from_rfc3339(value("Expiration")?)
                    .map_err(|_| Self::renewal_error())?
                    .with_timezone(&Utc);
                let credentials = S3Credentials::new(
                    value("AccessKeyId")?.to_owned(),
                    value("SecretAccessKey")?.to_owned(),
                    Some(value("SessionToken")?.to_owned()),
                )?;
                Ok((credentials, expiration))
            }
            TemporarySource::Container {
                endpoint,
                token_file,
            } => {
                let mut request = self.http.get(endpoint.clone());
                if let Some(token_file) = token_file {
                    let token = Self::read_token(token_file).await?;
                    request = request.header(AUTHORIZATION, token.as_str());
                }
                let body = Self::send(request).await?;
                let response: ContainerResponse =
                    serde_json::from_str(&body).map_err(|_| Self::renewal_error())?;
                let credentials = S3Credentials::new(
                    response.access_key_id,
                    response.secret_access_key,
                    Some(response.token),
                )?;
                Ok((credentials, response.expiration))
            }
        }
    }

    async fn read_token(path: &PathBuf) -> Result<Zeroizing<String>, CoreError> {
        let token = Zeroizing::new(
            read_to_string(path)
                .await
                .map_err(|_| Self::renewal_error())?,
        );
        let trimmed = token.trim();
        if trimmed.is_empty() || trimmed.len() > MAX_TOKEN_BYTES {
            return Err(Self::renewal_error());
        }
        Ok(Zeroizing::new(trimmed.to_owned()))
    }

    async fn send(request: RequestBuilder) -> Result<Zeroizing<String>, CoreError> {
        let mut response = request.send().await.map_err(|_| Self::renewal_error())?;
        if !response.status().is_success() {
            return Err(Self::renewal_error());
        }
        let mut body = Zeroizing::new(Vec::new());
        while let Some(chunk) = response.chunk().await.map_err(|_| Self::renewal_error())? {
            if chunk.len() > MAX_RESPONSE_BYTES.saturating_sub(body.len()) {
                return Err(Self::renewal_error());
            }
            body.extend_from_slice(&chunk);
        }
        String::from_utf8(body.to_vec())
            .map(Zeroizing::new)
            .map_err(|_| Self::renewal_error())
    }

    fn xml_value<'a>(body: &'a str, tag: &str) -> Option<&'a str> {
        let (_, rest) = body.split_once(&format!("<{tag}>"))?;
        let (value, _) = rest.split_once(&format!("</{tag}>"))?;
        Some(value.trim())
    }

    fn invalid_source() -> CoreError {
        CoreError::Blob {
            reason: "S3 credential source is invalid".into(),
        }
    }

    fn renewal_error() -> CoreError {
        CoreError::Blob {
            reason: "S3 temporary credentials could not be renewed".into(),
        }
    }
}

#[async_trait]
impl S3CredentialProvider for S3WorkloadIdentityCredentials {
    async fn credentials(&self) -> Result<S3Credentials, CoreError> {
        // The lock is held across the renewal so that concurrent requests make one call.
        let mut cached = self.cached.lock().await;
        let now = Utc::now();
        if let Some((credentials, expiration)) = cached.as_ref()
            && *expiration - now > RENEWAL_WINDOW
        {
            return Ok(credentials.clone());
        }
        match self.renew().await {
            Ok((credentials, expiration)) => {
                *cached = Some((credentials.clone(), expiration));
                Ok(credentials)
            }
            Err(error) => cached
                .as_ref()
                .filter(|(_, expiration)| *expiration > now)
                .map(|(credentials, _)| credentials.clone())
                .ok_or(error),
        }
    }
}

#[cfg(test)]
mod tests;
