use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError};
use reqwest::redirect::Policy;
use reqwest::{Client, Identity, Method, Response, StatusCode, Url};
use rustls::crypto::ring;
use serde::Deserialize;
use serde_json::Value;

use flektor_contracts::PinnedAddresses;

const MAX_KUBECONFIG_BYTES: usize = 1024 * 1024;
const MAX_JSON_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const MAX_LOG_BYTES: usize = 8 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct KubeconfigDocument {
    #[serde(rename = "current-context")]
    current_context: String,
    clusters: Vec<NamedCluster>,
    contexts: Vec<NamedContext>,
    users: Vec<NamedUser>,
    #[serde(default, rename = "apiVersion")]
    api_version: Option<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    preferences: Option<Value>,
    #[serde(default)]
    extensions: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedCluster {
    name: String,
    cluster: ClusterDocument,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct ClusterDocument {
    server: String,
    certificate_authority_data: Option<String>,
    #[serde(default)]
    certificate_authority: Option<String>,
    #[serde(default)]
    insecure_skip_tls_verify: bool,
    #[serde(default)]
    tls_server_name: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct NamedContext {
    name: String,
    context: ContextDocument,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ContextDocument {
    cluster: String,
    user: String,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default)]
    extensions: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct NamedUser {
    name: String,
    user: UserDocument,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct UserDocument {
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    token_file: Option<String>,
    #[serde(default)]
    client_certificate_data: Option<String>,
    #[serde(default)]
    client_key_data: Option<String>,
    #[serde(default)]
    exec: Option<Value>,
    #[serde(default)]
    auth_provider: Option<Value>,
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    password: Option<String>,
    #[serde(default, rename = "as")]
    as_: Option<String>,
}

#[derive(Clone)]
pub(crate) struct KubeClient {
    client: Client,
    server: Url,
    token: Option<String>,
}

pub(crate) struct KubeconfigAccess {
    pub(crate) client: KubeClient,
    sensitive_values: Vec<Vec<u8>>,
}

pub(crate) struct BoundedBody {
    pub(crate) bytes: Vec<u8>,
    pub(crate) truncated: bool,
}

impl KubeconfigAccess {
    pub(crate) fn sensitive_values(&self) -> &[Vec<u8>] {
        &self.sensitive_values
    }
}

impl KubeClient {
    pub(crate) fn connect(
        kubeconfig: &str,
        timeout: Duration,
        pinned_addresses: &PinnedAddresses,
    ) -> Result<KubeconfigAccess, OperatorError> {
        #[expect(
            deprecated,
            reason = "This process explicitly selects the ring provider because workspace feature unification can make rustls provider inference ambiguous."
        )]
        let _ = ring::default_provider().install_default();
        if kubeconfig.is_empty() || kubeconfig.len() > MAX_KUBECONFIG_BYTES || timeout.is_zero() {
            return Err(Self::config_error());
        }
        let document: KubeconfigDocument =
            serde_norway::from_str(kubeconfig).map_err(|_| Self::config_error())?;
        if document.current_context.is_empty()
            || document
                .api_version
                .as_deref()
                .is_some_and(|version| version != "v1")
            || document
                .kind
                .as_deref()
                .is_some_and(|kind| kind != "Config")
            || document.preferences.as_ref().is_some_and(|preferences| {
                preferences
                    .as_object()
                    .is_none_or(|object| !object.is_empty())
            })
            || !document.extensions.is_empty()
        {
            return Err(Self::config_error());
        }
        let context = document
            .contexts
            .iter()
            .find(|context| context.name == document.current_context)
            .ok_or_else(Self::config_error)?;
        if !context.context.extensions.is_empty() {
            return Err(Self::config_error());
        }
        if context
            .context
            .namespace
            .as_deref()
            .is_some_and(|namespace| !Self::valid_namespace(namespace))
        {
            return Err(Self::config_error());
        }
        let cluster = document
            .clusters
            .iter()
            .find(|cluster| cluster.name == context.context.cluster)
            .map(|cluster| &cluster.cluster)
            .ok_or_else(Self::config_error)?;
        let user = document
            .users
            .iter()
            .find(|user| user.name == context.context.user)
            .map(|user| &user.user)
            .ok_or_else(Self::config_error)?;
        if cluster.insecure_skip_tls_verify
            || cluster.certificate_authority.is_some()
            || cluster.tls_server_name.is_some()
            || user.exec.is_some()
            || user.auth_provider.is_some()
            || user.token_file.is_some()
            || user.username.is_some()
            || user.password.is_some()
            || user.as_.is_some()
        {
            return Err(Self::config_error());
        }

        let server = Url::parse(&cluster.server).map_err(|_| Self::config_error())?;
        if server.scheme() != "https"
            || server.host_str().is_none()
            || server.path() != "/"
            || server.query().is_some()
            || server.fragment().is_some()
            || !server.username().is_empty()
            || server.password().is_some()
        {
            return Err(Self::config_error());
        }
        let host = server.host_str().ok_or_else(Self::config_error)?;
        let port = server
            .port_or_known_default()
            .ok_or_else(Self::config_error)?;
        let ca_data = cluster
            .certificate_authority_data
            .as_deref()
            .ok_or_else(Self::config_error)?;
        let ca_pem = STANDARD.decode(ca_data).map_err(|_| Self::config_error())?;
        let ca = reqwest::Certificate::from_pem(&ca_pem).map_err(|_| Self::config_error())?;
        let mut builder = Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(Policy::none())
            .timeout(timeout)
            .tls_certs_only([ca]);
        if host.parse::<IpAddr>().is_err() {
            let addresses = pinned_addresses
                .lookup(host, port)
                .ok_or_else(Self::policy_error)?;
            if addresses.is_empty() || addresses.len() > 32 {
                return Err(Self::policy_error());
            }
            let sockets = addresses
                .iter()
                .map(|address| SocketAddr::new(*address, port))
                .collect::<Vec<_>>();
            builder = builder.resolve_to_addrs(host, &sockets);
        }

        let identity = match (
            user.client_certificate_data.as_deref(),
            user.client_key_data.as_deref(),
        ) {
            (Some(certificate), Some(private_key)) => {
                let certificate = STANDARD
                    .decode(certificate)
                    .map_err(|_| Self::config_error())?;
                let private_key = STANDARD
                    .decode(private_key)
                    .map_err(|_| Self::config_error())?;
                let mut pem = Vec::with_capacity(certificate.len() + private_key.len());
                pem.extend_from_slice(&certificate);
                pem.extend_from_slice(&private_key);
                builder =
                    builder.identity(Identity::from_pem(&pem).map_err(|_| Self::config_error())?);
                Some(pem)
            }
            (None, None) => None,
            _ => return Err(Self::config_error()),
        };
        let token = match (user.token.as_deref(), identity.is_some()) {
            (Some(token), false) if !token.is_empty() && !token.chars().any(char::is_control) => {
                Some(token.to_owned())
            }
            (None, true) => None,
            _ => return Err(Self::config_error()),
        };
        let client = builder.build().map_err(|_| Self::config_error())?;
        let mut sensitive_values = Vec::with_capacity(4);
        sensitive_values.push(kubeconfig.as_bytes().to_vec());
        if let Some(token) = &token {
            sensitive_values.push(token.as_bytes().to_vec());
        }
        if let Some(identity) = identity {
            sensitive_values.push(identity);
        }
        sensitive_values.push(ca_pem);
        Ok(KubeconfigAccess {
            client: Self {
                client,
                server,
                token,
            },
            sensitive_values,
        })
    }

    pub(crate) fn server(&self) -> &Url {
        &self.server
    }

    fn valid_namespace(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 63
            && value.split('.').all(|label| {
                !label.is_empty()
                    && label.bytes().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
                    })
                    && label
                        .as_bytes()
                        .first()
                        .is_some_and(u8::is_ascii_alphanumeric)
                    && label
                        .as_bytes()
                        .last()
                        .is_some_and(u8::is_ascii_alphanumeric)
            })
    }

    pub(crate) async fn request_json(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<(StatusCode, Value), OperatorError> {
        let response = self.request(method, path, body).await?;
        let status = response.status();
        let body = Self::read_bounded(response, MAX_JSON_RESPONSE_BYTES).await?;
        if body.truncated {
            return Err(Self::remote_failed());
        }
        if !status.is_success() && status != StatusCode::NOT_FOUND && status != StatusCode::CONFLICT
        {
            return Err(Self::status_error(status));
        }
        let value = if body.bytes.is_empty() && status.is_success() {
            Value::Null
        } else {
            serde_json::from_slice(&body.bytes).map_err(|_| Self::remote_failed())?
        };
        Ok((status, value))
    }

    pub(crate) async fn logs(
        &self,
        namespace: &str,
        pod_name: &str,
        stream: &str,
        maximum: usize,
    ) -> Result<BoundedBody, OperatorError> {
        if maximum == 0 || maximum > MAX_LOG_BYTES {
            return Err(Self::limit_error());
        }
        let path = format!(
            "/api/v1/namespaces/{namespace}/pods/{pod_name}/log?container=main&follow=false&limitBytes={}&stream={stream}",
            maximum.saturating_add(1)
        );
        let response = self.request(Method::GET, &path, None).await?;
        if !response.status().is_success() {
            return Err(Self::status_error(response.status()));
        }
        Self::read_bounded(response, maximum).await
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Response, OperatorError> {
        let url = self.server.join(path).map_err(|_| Self::config_error())?;
        let mut request = self.client.request(method, url);
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        request.send().await.map_err(|_| Self::transport_error())
    }

    async fn read_bounded(
        mut response: Response,
        maximum: usize,
    ) -> Result<BoundedBody, OperatorError> {
        let mut bytes = Vec::with_capacity(maximum.min(64 * 1024));
        let mut truncated = false;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| Self::transport_error())?
        {
            let available = maximum.saturating_sub(bytes.len());
            bytes.extend_from_slice(&chunk[..chunk.len().min(available)]);
            if chunk.len() > available {
                truncated = true;
                break;
            }
        }
        Ok(BoundedBody { bytes, truncated })
    }

    fn status_error(status: StatusCode) -> OperatorError {
        match status {
            StatusCode::UNAUTHORIZED => OperatorError::new(
                "EXTERNAL_AUTH_FAILED",
                "Kubernetes API authentication was rejected",
            )
            .with_kind(ConnectorErrorKind::Authentication),
            StatusCode::FORBIDDEN => Self::policy_error(),
            _ => Self::remote_failed(),
        }
    }

    fn config_error() -> OperatorError {
        OperatorError::new("EXTERNAL_AUTH_FAILED", "Kubernetes credentials are invalid")
            .with_kind(ConnectorErrorKind::Authentication)
    }

    fn policy_error() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "Kubernetes API access is outside the Host profile",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }

    fn limit_error() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_LIMIT_EXCEEDED",
            "Kubernetes response exceeded its configured limit",
        )
        .with_kind(ConnectorErrorKind::RateLimited)
    }

    fn remote_failed() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_REMOTE_FAILED",
            "Kubernetes API returned an invalid response",
        )
        .with_kind(ConnectorErrorKind::Terminal)
    }

    fn transport_error() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_AUTH_FAILED",
            "Kubernetes API TLS or connection failed",
        )
        .with_kind(ConnectorErrorKind::Authentication)
    }
}

#[cfg(test)]
mod tests {
    use crate::provider_kubernetes::client::KubeClient;
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use flektor_contracts::PinnedAddresses;
    use reqwest::Method;
    use rustls::ServerConfig;
    #[allow(
        deprecated,
        reason = "Keep the established ring provider until a post-quantum-capable provider migration is reviewed."
    )]
    use rustls::crypto::ring::default_provider as CryptoRingDefaultProvider;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;
    use tokio_rustls::TlsAcceptor;
    use url::Url;

    const API_CERTIFICATE: &[u8] = include_bytes!("../tests/fixtures/kube-api-cert.der");
    const API_PRIVATE_KEY: &[u8] = include_bytes!("../tests/fixtures/kube-api-key.der");
    const API_CA_PEM: &[u8] = include_bytes!("../tests/fixtures/kube-api-ca.pem");
    const WRONG_CA_PEM: &[u8] = include_bytes!("../tests/fixtures/kube-api-wrong-ca.pem");

    fn kubeconfig() -> &'static str {
        "apiVersion: v1\nkind: Config\ncurrent-context: job\nclusters:\n- name: cluster\n  cluster:\n    server: https://kube.example:6443\n    certificate-authority-data: aW52YWxpZA==\ncontexts:\n- name: job\n  context:\n    cluster: cluster\n    user: job\nusers:\n- name: job\n  user:\n    token: secret-token\n"
    }

    fn kubeconfig_for(server: &Url, certificate_authority: &[u8]) -> String {
        format!(
            "apiVersion: v1\nkind: Config\ncurrent-context: job\nclusters:\n- name: cluster\n  cluster:\n    server: {server}\n    certificate-authority-data: {}\ncontexts:\n- name: job\n  context:\n    cluster: cluster\n    user: job\nusers:\n- name: job\n  user:\n    token: test-token\n",
            STANDARD.encode(certificate_authority)
        )
    }

    async fn start_tls_server() -> (Url, JoinHandle<()>, mpsc::UnboundedReceiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind API fixture");
        let address: SocketAddr = listener.local_addr().expect("fixture address");
        #[expect(
            deprecated,
            reason = "The TLS fixture must use the same ring provider explicitly selected by the Kubernetes client."
        )]
        let config = ServerConfig::builder_with_provider(Arc::new(CryptoRingDefaultProvider()))
            .with_safe_default_protocol_versions()
            .expect("safe TLS versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(API_CERTIFICATE.to_vec())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(API_PRIVATE_KEY.to_vec())),
            )
            .expect("fixture certificate and private key");
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let (request_sender, request_receiver) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                let request_sender = request_sender.clone();
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(socket).await else {
                        return;
                    };
                    let mut request = Vec::new();
                    let mut chunk = [0; 4096];
                    loop {
                        let Ok(read) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&chunk[..read]);
                        if request.windows(4).any(|window| window == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let body = b"{\"gitVersion\":\"v1.32.0\"}";
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        body.len(),
                        String::from_utf8_lossy(body)
                    );
                    if stream.write_all(response.as_bytes()).await.is_ok() {
                        let _ = request_sender.send(String::from_utf8_lossy(&request).into_owned());
                    }
                });
            }
        });
        (
            Url::parse(&format!("https://{address}/")).expect("fixture URL"),
            task,
            request_receiver,
        )
    }

    #[test]
    fn kubeconfig_with_exec_authentication_is_rejected() {
        // Arrange
        let value = kubeconfig().replace(
            "    token: secret-token",
            "    exec:\n      command: cloud-login",
        );

        // Act
        let result =
            KubeClient::connect(&value, Duration::from_secs(1), &PinnedAddresses::default());

        // Assert
        assert!(result.is_err());
        assert_eq!(
            result.err().expect("exec authentication is rejected").code,
            "EXTERNAL_AUTH_FAILED"
        );
    }

    #[test]
    fn kubeconfig_rejects_unpinned_dns_and_insecure_tls() {
        // Arrange
        let value = kubeconfig();

        // Act
        let result =
            KubeClient::connect(value, Duration::from_secs(1), &PinnedAddresses::default());

        // Assert
        assert!(result.is_err());
        assert_eq!(
            result.err().expect("DNS requires egress pins").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[tokio::test]
    async fn trusted_api_certificate_allows_a_bounded_authenticated_request() {
        // Arrange
        let (server, task, mut requests) = start_tls_server().await;
        let config = kubeconfig_for(&server, API_CA_PEM);
        let access =
            KubeClient::connect(&config, Duration::from_secs(2), &PinnedAddresses::default())
                .expect("trusted kubeconfig");

        // Act
        let response = access
            .client
            .request_json(Method::GET, "/version", None)
            .await;

        // Assert
        let (_, version) = response.expect("API response");
        assert_eq!(version["gitVersion"], "v1.32.0");
        let request = requests.try_recv().expect("fixture received request");
        assert!(request.contains("authorization: Bearer test-token"));
        task.abort();
    }

    #[tokio::test]
    async fn invalid_server_certificate_is_rejected() {
        // Arrange
        let (server, task, _) = start_tls_server().await;
        let config = kubeconfig_for(&server, WRONG_CA_PEM);
        let access =
            KubeClient::connect(&config, Duration::from_secs(2), &PinnedAddresses::default())
                .expect("valid kubeconfig with an untrusted server CA");

        // Act
        let result = access
            .client
            .request_json(Method::GET, "/version", None)
            .await;

        // Assert
        assert_eq!(
            result.expect_err("untrusted server certificate").code,
            "EXTERNAL_AUTH_FAILED"
        );
        task.abort();
    }
}
