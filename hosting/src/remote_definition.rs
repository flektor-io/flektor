use reqwest::header::ETAG as HeaderETAG;
use reqwest::header::LOCATION as HeaderLOCATION;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::lookup_host as NetLookupHost;

use crate::contracts::ports::{
    AuthorizedUrl, EgressAuthorizer, EgressError, EgressPolicy, EgressRequest, EgressResolver,
    PolicyEgressAuthorizer,
};
use crate::domain::runtime::RequestFingerprint;
use crate::domain::workflow::{
    DefinitionDigest, RemoteReference, RemoteReferenceType, RemoteResolveError, RemoteResolverPort,
    ResolvedRemote,
};
use async_trait::async_trait;
use flektor_contracts::egress::{PinnedClientError, PinnedClientPool};
use futures::StreamExt;
use url::Url;

const DEFAULT_MAX_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_MAX_REDIRECTS: u8 = 5;

pub struct SystemEgressResolver;

#[async_trait]
impl EgressResolver for SystemEgressResolver {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<IpAddr>, EgressError> {
        NetLookupHost((host, port))
            .await
            .map(|addresses| addresses.map(|address| address.ip()).collect())
            .map_err(|error| EgressError::Resolution {
                host: host.into(),
                message: error.to_string(),
            })
    }
}

pub struct HttpRemoteResolver {
    pinned_clients: PinnedClientPool,
    authorizer: Arc<dyn EgressAuthorizer>,
    max_bytes: usize,
    max_redirects: u8,
    timeout: Duration,
}

impl HttpRemoteResolver {
    pub fn new(
        authorizer: Arc<dyn EgressAuthorizer>,
        max_bytes: usize,
        max_redirects: u8,
        timeout: Duration,
    ) -> Result<Self, RemoteResolveError> {
        if max_bytes == 0 || timeout.is_zero() {
            return Err(RemoteResolveError::InvalidContent);
        }
        let pinned_clients = PinnedClientPool::new(None)
            .map_err(|_| RemoteResolveError::Network { retryable: false })?;
        Ok(Self {
            pinned_clients,
            authorizer,
            max_bytes,
            max_redirects,
            timeout,
        })
    }

    /// Reuses a host-managed pool for authorized remote-definition clients.
    pub fn with_pinned_pool(mut self, pool: PinnedClientPool) -> Self {
        self.pinned_clients = pool;
        self
    }

    fn map_egress_error(error: &EgressError) -> RemoteResolveError {
        match error {
            EgressError::OriginNotAllowed(_)
            | EgressError::PrivateAddress { .. }
            | EgressError::CredentialsInUrl
            | EgressError::UnsupportedScheme(_)
            | EgressError::MissingHost
            | EgressError::RedirectNotAuthorized => RemoteResolveError::Unauthorized,
            EgressError::Resolution { .. } => RemoteResolveError::Network { retryable: true },
            EgressError::RedirectLimit => RemoteResolveError::InvalidContent,
        }
    }

    fn map_client_error(error: &PinnedClientError) -> RemoteResolveError {
        match error {
            PinnedClientError::MissingPin
            | PinnedClientError::InvalidMetadata
            | PinnedClientError::MissingHost => RemoteResolveError::Unauthorized,
            PinnedClientError::PoolUnavailable | PinnedClientError::ClientBuild(_) => {
                RemoteResolveError::Network { retryable: false }
            }
        }
    }

    pub fn with_policy(policy: EgressPolicy) -> Result<Self, RemoteResolveError> {
        if policy.allowed_origins.is_empty() {
            return Err(RemoteResolveError::Unauthorized);
        }
        let timeout = policy.request_timeout;
        let max_redirects = policy.max_redirects.min(DEFAULT_MAX_REDIRECTS);
        let max_bytes = policy.max_response_bytes.min(DEFAULT_MAX_BYTES);
        let authorizer = Arc::new(PolicyEgressAuthorizer::new(policy, SystemEgressResolver));
        Self::new(authorizer, max_bytes, max_redirects, timeout)
    }

    async fn fetch(
        &self,
        initial_url: Url,
    ) -> Result<(Vec<u8>, Url, Option<String>), RemoteResolveError> {
        let mut url = initial_url;
        let mut authorized = self
            .authorize(url.clone())
            .await
            .map_err(|error| Self::map_egress_error(&error))?;
        for redirect_count in 0..=self.max_redirects {
            let client = self
                .pinned_clients
                .client_for_authorized(&authorized)
                .map_err(|error| Self::map_client_error(&error))?;
            let response = client
                .get(authorized.url().clone())
                .timeout(self.timeout)
                .send()
                .await
                .map_err(|error| {
                    if error.is_timeout() {
                        RemoteResolveError::Timeout
                    } else {
                        RemoteResolveError::Network { retryable: true }
                    }
                })?;
            if response.status().is_redirection() {
                if redirect_count == self.max_redirects {
                    return Err(RemoteResolveError::InvalidContent);
                }
                let location = response
                    .headers()
                    .get(HeaderLOCATION)
                    .and_then(|value| value.to_str().ok())
                    .ok_or(RemoteResolveError::InvalidContent)?;
                url = authorized
                    .url()
                    .join(location)
                    .map_err(|_| RemoteResolveError::InvalidContent)?;
                authorized = self
                    .authorizer
                    .authorize_redirect(&authorized, url.clone())
                    .await
                    .map_err(|error| Self::map_egress_error(&error))?;
                continue;
            }
            if response.status() == reqwest::StatusCode::NOT_FOUND {
                return Err(RemoteResolveError::NotFound);
            }
            if response.status() == reqwest::StatusCode::UNAUTHORIZED
                || response.status() == reqwest::StatusCode::FORBIDDEN
            {
                return Err(RemoteResolveError::Unauthorized);
            }
            if response.status().is_server_error()
                || response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS
            {
                return Err(RemoteResolveError::Network { retryable: true });
            }
            if !response.status().is_success() {
                return Err(RemoteResolveError::InvalidContent);
            }
            if response
                .content_length()
                .is_some_and(|length| length > self.max_bytes as u64)
            {
                return Err(RemoteResolveError::InvalidContent);
            }
            let revision = response
                .headers()
                .get(HeaderETAG)
                .and_then(|value| value.to_str().ok())
                .filter(|value| !value.is_empty() && value.len() <= 256 && !value.contains('\n'))
                .map(str::to_owned);
            let mut bytes = Vec::new();
            let mut stream = response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|_| RemoteResolveError::Network { retryable: true })?;
                if bytes.len().saturating_add(chunk.len()) > self.max_bytes {
                    return Err(RemoteResolveError::InvalidContent);
                }
                bytes.extend_from_slice(&chunk);
            }
            return Ok((bytes, authorized.url().clone(), revision));
        }
        Err(RemoteResolveError::InvalidContent)
    }

    async fn authorize(&self, url: Url) -> Result<AuthorizedUrl, EgressError> {
        self.authorizer
            .authorize(EgressRequest::new(url, "GET"))
            .await
    }
}

#[async_trait]
impl RemoteResolverPort for HttpRemoteResolver {
    async fn resolve(
        &self,
        reference: &RemoteReference,
        _fingerprint: Option<&RequestFingerprint>,
    ) -> Result<ResolvedRemote, RemoteResolveError> {
        if reference.reference_type != RemoteReferenceType::Http {
            return Err(RemoteResolveError::InvalidContent);
        }
        let url =
            Url::parse(&reference.source_ref).map_err(|_| RemoteResolveError::InvalidContent)?;
        let (bytes, final_url, etag) = self.fetch(url).await?;
        let digest = DefinitionDigest::from_canonical_bytes(&bytes);
        if reference
            .expected_digest
            .as_ref()
            .is_some_and(|expected| expected != &digest)
        {
            return Err(RemoteResolveError::DigestMismatch);
        }
        let revision = etag
            .or_else(|| reference.revision_hint.clone())
            .unwrap_or_else(|| digest.to_string());
        let mut immutable_url = final_url;
        immutable_url.set_query(None);
        immutable_url.set_fragment(None);
        Ok(ResolvedRemote {
            bytes,
            immutable_reference: format!("{}@{digest}", immutable_url),
            resolved_revision: revision,
            source_ref: Some(reference.source_ref.clone()),
            entrypoint: reference.entrypoint.clone(),
            resolver: Some("http".into()),
            signature: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::IpAddr;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use crate::contracts::ports::{
        EgressAuthorizer, EgressError, EgressPolicy, EgressResolver, OriginRule,
        PolicyEgressAuthorizer,
    };
    use crate::domain::workflow::{
        DefinitionDigest, RemoteReference, RemoteReferenceType, RemoteResolveError,
        RemoteResolverPort,
    };
    use crate::protocol_impl::remote_definition::HttpRemoteResolver;
    use async_trait::async_trait;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::spawn;

    fn policy(port: u16) -> EgressPolicy {
        EgressPolicy {
            allowed_origins: [OriginRule::new("http", "127.0.0.1", Some(port))]
                .into_iter()
                .collect(),
            allow_private_networks: true,
            ..EgressPolicy::default()
        }
    }

    struct LoopbackResolver {
        calls: Arc<Mutex<Vec<(String, u16)>>>,
    }

    #[async_trait]
    impl EgressResolver for LoopbackResolver {
        async fn resolve(&self, host: &str, port: u16) -> Result<Vec<IpAddr>, EgressError> {
            self.calls
                .lock()
                .expect("resolver lock")
                .push((host.to_owned(), port));
            Ok(vec!["127.0.0.1".parse().expect("loopback")])
        }
    }

    #[tokio::test]
    async fn resolver_rejects_non_http_references() {
        let resolver = HttpRemoteResolver::with_policy(policy(80)).expect("resolver");
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Git,
            source_ref: "https://example.invalid/workflow".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };

        let result = resolver.resolve(&reference, None).await;

        assert_eq!(result, Err(RemoteResolveError::InvalidContent));
    }

    #[tokio::test]
    async fn resolver_rejects_credentials_in_http_urls_before_network_io() {
        let resolver = HttpRemoteResolver::with_policy(policy(80)).expect("resolver");
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://user:secret@example.invalid/workflow".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };

        let result = resolver.resolve(&reference, None).await;

        assert_eq!(result, Err(RemoteResolveError::Unauthorized));
    }

    #[tokio::test]
    async fn resolver_bounds_http_body_and_preserves_etag_revision() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("listener");
        let port = listener.local_addr().expect("address").port();
        let server = spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("connection");
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).await.expect("request");
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nETag: \"v1\"\r\nConnection: close\r\n\r\nworkflow",
                )
                .await
                .expect("response");
        });
        let mut resolver = HttpRemoteResolver::with_policy(policy(port)).expect("resolver");
        resolver.max_bytes = 8;
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: format!("http://127.0.0.1:{port}/workflow?cache=1"),
            parameters: BTreeMap::new(),
            expected_digest: Some(DefinitionDigest::from_canonical_bytes(b"workflow")),
            revision_hint: None,
            entrypoint: Some("workflow".into()),
        };

        let result = resolver
            .resolve(&reference, None)
            .await
            .expect("resolution");

        assert_eq!(result.bytes, b"workflow");
        assert_eq!(result.resolved_revision, "\"v1\"");
        assert_eq!(
            result.immutable_reference,
            format!(
                "http://127.0.0.1:{port}/workflow@sha256:da7f739f627198465eeab537a6f7a435dc4a0c332f9e4a8462293eb3f4ab7ee0"
            )
        );
        server.await.expect("server");
    }

    #[tokio::test]
    async fn remote_resolver_pins_each_redirect_hop() {
        // Arrange
        let first_listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("first listener");
        let first_port = first_listener.local_addr().expect("first address").port();
        let second_listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("second listener");
        let second_port = second_listener.local_addr().expect("second address").port();
        let first_server = spawn(async move {
            let (mut stream, _) = first_listener.accept().await.expect("first request");
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).await;
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: http://second.test:{second_port}/workflow\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("redirect");
        });
        let second_server = spawn(async move {
            let (mut stream, _) = second_listener.accept().await.expect("second request");
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).await;
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nworkflow",
                )
                .await
                .expect("workflow response");
        });
        let calls = Arc::new(Mutex::new(Vec::new()));
        let policy = EgressPolicy {
            allowed_origins: [
                OriginRule::new("http", "first.test", Some(first_port)),
                OriginRule::new("http", "second.test", Some(second_port)),
            ]
            .into_iter()
            .collect(),
            allow_private_networks: true,
            ..Default::default()
        };
        let authorizer: Arc<dyn EgressAuthorizer> = Arc::new(PolicyEgressAuthorizer::new(
            policy,
            LoopbackResolver {
                calls: Arc::clone(&calls),
            },
        ));
        let resolver = HttpRemoteResolver::new(authorizer, 1_024, 2, Duration::from_secs(3))
            .expect("resolver");
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: format!("http://first.test:{first_port}/start"),
            parameters: BTreeMap::new(),
            expected_digest: Some(DefinitionDigest::from_canonical_bytes(b"workflow")),
            revision_hint: None,
            entrypoint: None,
        };

        // Act
        let result = resolver
            .resolve(&reference, None)
            .await
            .expect("resolution");
        first_server.await.expect("first server");
        second_server.await.expect("second server");

        // Assert
        assert_eq!(result.bytes, b"workflow");
        assert_eq!(
            *calls.lock().expect("resolver lock"),
            vec![
                ("first.test".into(), first_port),
                ("second.test".into(), second_port)
            ]
        );
    }
}
