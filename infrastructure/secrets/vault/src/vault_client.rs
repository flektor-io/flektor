use reqwest::header::CONTENT_TYPE as HeaderCONTENTTYPE;
use reqwest::redirect::Policy as RedirectPolicy;
use std::sync::Arc;
use std::time::{Duration, Instant};

use flektor_contracts::ports::{SecretError, SecretProvider, SecretString};
use flektor_contracts::tls;
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tokio::sync::{Mutex, RwLock};

use crate::options::{VaultAuthentication, VaultConfigurationError, VaultOptions};

const MAX_AUTH_CREDENTIAL_BYTES: usize = 16_384;
const MAX_AUTH_REQUEST_BYTES: usize = 32_768;

enum SendError {
    Unavailable,
    ResponseTooLarge(usize),
}

struct AuthLease {
    token: Arc<SecretString>,
    refresh_at: Instant,
    renewable: bool,
}

pub(crate) struct ParsedSecretReference {
    pub(crate) path: String,
    pub(crate) field: String,
    pub(crate) version: Option<u64>,
}

pub(crate) struct VaultClient {
    options: VaultOptions,
    client: Client,
    credential_provider: Arc<dyn SecretProvider>,
    lease: RwLock<Option<AuthLease>>,
    auth_gate: Mutex<()>,
}

impl VaultClient {
    pub(crate) fn new(
        options: VaultOptions,
        credential_provider: Arc<dyn SecretProvider>,
    ) -> Result<Self, VaultConfigurationError> {
        options.validate()?;
        tls::initialize_tls_provider().map_err(|_| VaultConfigurationError::Invalid)?;
        let client = Client::builder()
            .timeout(options.request_timeout)
            .redirect(RedirectPolicy::none())
            .build()
            .map_err(|_| VaultConfigurationError::Invalid)?;
        Ok(Self {
            options,
            client,
            credential_provider,
            lease: RwLock::new(None),
            auth_gate: Mutex::new(()),
        })
    }

    pub(crate) async fn read(&self, path: &str, field: &str) -> Result<SecretString, SecretError> {
        self.read_version(path, field, None).await
    }

    pub(crate) async fn read_version(
        &self,
        path: &str,
        field: &str,
        version: Option<u64>,
    ) -> Result<SecretString, SecretError> {
        let data_path = self.data_path(path)?;
        let response = match version {
            Some(version) => self.request_version(&data_path, version).await?,
            None => self.request(Method::GET, &data_path, None).await?,
        };
        let fields = response
            .get("data")
            .and_then(|data| data.get("data"))
            .and_then(Value::as_object)
            .ok_or_else(Self::invalid_response)?;
        let value = fields
            .get(field)
            .ok_or_else(|| SecretError::NotFound(String::new()))?;
        let value = value
            .as_str()
            .filter(|value| !value.is_empty())
            .ok_or_else(Self::invalid_response)?;
        if value.len() > self.options.max_secret_bytes {
            return Err(SecretError::LimitExceeded {
                limit: "secret bytes".into(),
                measured: value.len(),
                max: self.options.max_secret_bytes,
            });
        }
        Ok(SecretString::new(value))
    }

    pub(crate) async fn write_cas_zero(
        &self,
        path: &str,
        field: &str,
        secret: &str,
    ) -> Result<(), SecretError> {
        if secret.len() > self.options.max_secret_bytes {
            return Err(SecretError::LimitExceeded {
                limit: "secret bytes".into(),
                measured: secret.len(),
                max: self.options.max_secret_bytes,
            });
        }
        let body = json!({"data": {(field): secret}, "options": {"cas": 0}});
        self.request(Method::POST, &self.data_path(path)?, Some(&body))
            .await?;
        Ok(())
    }

    pub(crate) async fn ready(&self) -> Result<(), SecretError> {
        self.request(Method::GET, "auth/token/lookup-self", None)
            .await
            .map(|_| ())
    }

    pub(crate) async fn read_named(&self, name: &str) -> Result<SecretString, SecretError> {
        let reference = self.parse_versioned_name(name)?;
        self.read_version(&reference.path, &reference.field, reference.version)
            .await
    }

    pub(crate) fn reference(&self, path: &str, field: &str) -> String {
        format!("vault:{}/{path}#{field}", self.options.mount)
    }

    pub(crate) fn versioned_reference(&self, path: &str, field: &str, version: u64) -> String {
        format!("{}?version={version}", self.reference(path, field))
    }

    pub(crate) fn parse_reference(
        &self,
        reference: &str,
    ) -> Result<ParsedSecretReference, SecretError> {
        let name = reference
            .strip_prefix("vault:")
            .ok_or_else(Self::invalid_reference)?;
        self.parse_versioned_name(name)
    }

    pub(crate) fn parse_secret_name(&self, name: &str) -> Result<(String, String), SecretError> {
        let reference = self.parse_versioned_name(name)?;
        Ok((reference.path, reference.field))
    }

    fn parse_versioned_name(&self, name: &str) -> Result<ParsedSecretReference, SecretError> {
        let name = name.strip_prefix("vault:").unwrap_or(name);
        let (path, field_and_version) = name.split_once('#').ok_or_else(Self::invalid_reference)?;
        let (field, version) = match field_and_version.split_once("?version=") {
            Some((field, value)) => {
                let version = value
                    .parse::<u64>()
                    .ok()
                    .filter(|version| *version > 0)
                    .ok_or_else(Self::invalid_reference)?;
                (field, Some(version))
            }
            None if !field_and_version.contains('?') => (field_and_version, None),
            None => return Err(Self::invalid_reference()),
        };
        let path = path
            .strip_prefix(&format!("{}/", self.options.mount))
            .unwrap_or(path);
        if !valid_path(path) || !valid_component(field) {
            return Err(Self::invalid_reference());
        }
        Ok(ParsedSecretReference {
            path: path.to_owned(),
            field: field.to_owned(),
            version,
        })
    }

    pub(crate) async fn rotation_versions(
        &self,
        path: &str,
    ) -> Result<Option<(u64, Option<u64>)>, SecretError> {
        let metadata_path = self.metadata_path(path)?;
        let response = self.request(Method::GET, &metadata_path, None).await?;
        let data = response.get("data").ok_or_else(Self::invalid_response)?;
        let custom_metadata = data
            .get("custom_metadata")
            .and_then(Value::as_object)
            .ok_or_else(Self::invalid_response)?;
        let versions = data
            .get("versions")
            .and_then(Value::as_object)
            .ok_or_else(Self::invalid_response)?;

        let Some(current) = metadata_version(custom_metadata.get("flektor_current_version")) else {
            return Ok(None);
        };
        if !version_is_available(versions, current) {
            return Ok(None);
        }
        let next = match custom_metadata.get("flektor_next_version") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let Some(version) = metadata_version(Some(value)) else {
                    return Ok(None);
                };
                if version == current || !version_is_available(versions, version) {
                    return Ok(None);
                }
                Some(version)
            }
        };
        Ok(Some((current, next)))
    }

    fn data_path(&self, path: &str) -> Result<String, SecretError> {
        if !valid_path(path) {
            return Err(Self::invalid_reference());
        }
        Ok(format!("{}/data/{path}", self.options.mount))
    }

    fn metadata_path(&self, path: &str) -> Result<String, SecretError> {
        if !valid_path(path) {
            return Err(Self::invalid_reference());
        }
        Ok(format!("{}/metadata/{path}", self.options.mount))
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, SecretError> {
        self.request_at_version(method, path, body, None).await
    }

    async fn request_version(&self, path: &str, version: u64) -> Result<Value, SecretError> {
        self.request_at_version(Method::GET, path, None, Some(version))
            .await
    }

    async fn request_at_version(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        version: Option<u64>,
    ) -> Result<Value, SecretError> {
        let body = body
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|_| Self::invalid_response())?;
        if body
            .as_ref()
            .is_some_and(|body| body.len() > self.options.max_secret_bytes.saturating_add(4_096))
        {
            return Err(SecretError::LimitExceeded {
                limit: "Vault request bytes".into(),
                measured: body.as_ref().map_or(0, Vec::len),
                max: self.options.max_secret_bytes.saturating_add(4_096),
            });
        }
        let mut transient_retries = 0;
        let mut reauthenticated = false;
        loop {
            let token = self.access_token().await?;
            let response = self
                .send(
                    &method,
                    path,
                    body.as_deref(),
                    Some(token.as_ref()),
                    version,
                )
                .await;
            let (status, response_body) = match response {
                Ok(response) => response,
                Err(SendError::Unavailable) if transient_retries < self.options.max_retries => {
                    transient_retries += 1;
                    continue;
                }
                Err(SendError::Unavailable) => return Err(Self::unavailable()),
                Err(SendError::ResponseTooLarge(measured)) => {
                    return Err(SecretError::LimitExceeded {
                        limit: "Vault response bytes".into(),
                        measured,
                        max: self.options.max_response_bytes,
                    });
                }
            };
            if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
                && !reauthenticated
            {
                self.invalidate(&token).await;
                reauthenticated = true;
                continue;
            }
            if status.is_server_error() && transient_retries < self.options.max_retries {
                transient_retries += 1;
                continue;
            }
            if !status.is_success() {
                return Err(Self::status_error(status));
            }
            return serde_json::from_slice(&response_body).map_err(|_| Self::invalid_response());
        }
    }

    async fn send(
        &self,
        method: &Method,
        path: &str,
        body: Option<&[u8]>,
        token: Option<&SecretString>,
        version: Option<u64>,
    ) -> Result<(StatusCode, Vec<u8>), SendError> {
        let mut url = self.options.address.clone();
        url.set_path(&format!("/v1/{path}"));
        if let Some(version) = version {
            url.query_pairs_mut()
                .append_pair("version", &version.to_string());
        }
        let mut request = self.client.request(method.clone(), url);
        if let Some(token) = token {
            request = request.header("X-Vault-Token", token.expose());
        }
        if let Some(body) = body {
            request = request
                .header(HeaderCONTENTTYPE, "application/json")
                .body(body.to_vec());
        }
        let mut response = request.send().await.map_err(|_| SendError::Unavailable)?;
        if let Some(length) = response
            .content_length()
            .filter(|length| *length > self.options.max_response_bytes as u64)
        {
            return Err(SendError::ResponseTooLarge(
                usize::try_from(length).unwrap_or(usize::MAX),
            ));
        }
        let mut bytes = Vec::with_capacity(self.options.max_response_bytes.min(16_384));
        while let Some(chunk) = response.chunk().await.map_err(|_| SendError::Unavailable)? {
            if bytes.len().saturating_add(chunk.len()) > self.options.max_response_bytes {
                return Err(SendError::ResponseTooLarge(
                    bytes.len().saturating_add(chunk.len()),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok((response.status(), bytes))
    }

    async fn access_token(&self) -> Result<Arc<SecretString>, SecretError> {
        if let Some(lease) = self.lease.read().await.as_ref()
            && lease.refresh_at > Instant::now()
        {
            return Ok(Arc::clone(&lease.token));
        }
        let _auth_guard = self.auth_gate.lock().await;
        if let Some(lease) = self.lease.read().await.as_ref()
            && lease.refresh_at > Instant::now()
        {
            return Ok(Arc::clone(&lease.token));
        }

        let previous = self.lease.read().await.as_ref().map(|lease| {
            (
                Arc::clone(&lease.token),
                lease.renewable,
                lease.refresh_at <= Instant::now(),
            )
        });
        if let Some((token, renewable, refresh_due)) = previous
            && renewable
            && refresh_due
            && let Ok(lease) = self.renew(&token).await
        {
            let token = Arc::clone(&lease.token);
            *self.lease.write().await = Some(lease);
            return Ok(token);
        }
        let lease = self.authenticate().await?;
        let token = Arc::clone(&lease.token);
        *self.lease.write().await = Some(lease);
        Ok(token)
    }

    async fn authenticate(&self) -> Result<AuthLease, SecretError> {
        match &self.options.authentication {
            VaultAuthentication::Token { token_handle } => {
                let secret = self.credential_provider.resolve(token_handle).await?;
                Self::validate_auth_credential(&secret)?;
                let token = secret.shared();
                let lookup = self
                    .send(
                        &Method::GET,
                        "auth/token/lookup-self",
                        None,
                        Some(token.as_ref()),
                        None,
                    )
                    .await
                    .map_err(|error| Self::send_error(&error, self.options.max_response_bytes))?;
                if !lookup.0.is_success() {
                    return Err(Self::status_error(lookup.0));
                }
                let data: Value =
                    serde_json::from_slice(&lookup.1).map_err(|_| Self::invalid_response())?;
                Ok(Self::lease_from_existing(token, &data, &self.options))
            }
            VaultAuthentication::AppRole {
                role_id_handle,
                secret_id_handle,
                mount,
            } => {
                let role_id = self.credential_provider.resolve(role_id_handle).await?;
                let secret_id = self.credential_provider.resolve(secret_id_handle).await?;
                Self::validate_auth_credential(&role_id)?;
                Self::validate_auth_credential(&secret_id)?;
                let body = json!({"role_id": role_id.expose(), "secret_id": secret_id.expose()});
                self.login(&format!("auth/{mount}/login"), &body).await
            }
            VaultAuthentication::Kubernetes {
                role,
                jwt_handle,
                mount,
            } => {
                let jwt = self.credential_provider.resolve(jwt_handle).await?;
                Self::validate_auth_credential(&jwt)?;
                let body = json!({"role": role, "jwt": jwt.expose()});
                self.login(&format!("auth/{mount}/login"), &body).await
            }
        }
    }

    async fn login(&self, path: &str, body: &Value) -> Result<AuthLease, SecretError> {
        let body = serde_json::to_vec(body).map_err(|_| Self::invalid_response())?;
        if body.len() > MAX_AUTH_REQUEST_BYTES {
            return Err(SecretError::LimitExceeded {
                limit: "Vault authentication request bytes".into(),
                measured: body.len(),
                max: MAX_AUTH_REQUEST_BYTES,
            });
        }
        let (status, response) = self
            .send(&Method::POST, path, Some(&body), None, None)
            .await
            .map_err(|error| Self::send_error(&error, self.options.max_response_bytes))?;
        if !status.is_success() {
            return Err(Self::status_error(status));
        }
        let response: Value =
            serde_json::from_slice(&response).map_err(|_| Self::invalid_response())?;
        let auth = response.get("auth").ok_or_else(Self::invalid_response)?;
        let token = auth
            .get("client_token")
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .ok_or_else(Self::invalid_response)?;
        Ok(Self::lease_from_login(token, auth, &self.options))
    }

    async fn renew(&self, token: &SecretString) -> Result<AuthLease, SecretError> {
        let (status, body) = self
            .send(
                &Method::POST,
                "auth/token/renew-self",
                Some(b"{}"),
                Some(token),
                None,
            )
            .await
            .map_err(|error| Self::send_error(&error, self.options.max_response_bytes))?;
        if !status.is_success() {
            return Err(Self::status_error(status));
        }
        let response: Value =
            serde_json::from_slice(&body).map_err(|_| Self::invalid_response())?;
        let auth = response.get("auth").ok_or_else(Self::invalid_response)?;
        let refreshed_token = auth
            .get("client_token")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| token.expose());
        Ok(Self::lease_from_login(refreshed_token, auth, &self.options))
    }

    fn lease_from_login(token: &str, auth: &Value, options: &VaultOptions) -> AuthLease {
        let lease_duration = auth
            .get("lease_duration")
            .and_then(Value::as_u64)
            .filter(|seconds| *seconds > 0)
            .unwrap_or(300);
        let lifetime = Duration::from_secs(lease_duration);
        let refresh_in = lifetime.saturating_sub(options.refresh_before_expiry);
        AuthLease {
            token: SecretString::new(token).shared(),
            refresh_at: Instant::now() + refresh_in,
            renewable: auth
                .get("renewable")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }
    }

    fn lease_from_existing(
        token: Arc<SecretString>,
        response: &Value,
        options: &VaultOptions,
    ) -> AuthLease {
        let data = response.get("data").unwrap_or(response);
        let ttl = data
            .get("ttl")
            .and_then(Value::as_u64)
            .filter(|seconds| *seconds > 0)
            .unwrap_or(300);
        let lifetime = Duration::from_secs(ttl);
        AuthLease {
            token,
            refresh_at: Instant::now() + lifetime.saturating_sub(options.refresh_before_expiry),
            renewable: data
                .get("renewable")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }
    }

    async fn invalidate(&self, token: &SecretString) {
        let mut lease = self.lease.write().await;
        if lease
            .as_ref()
            .is_some_and(|lease| lease.token.expose() == token.expose())
        {
            *lease = None;
        }
    }

    fn status_error(status: StatusCode) -> SecretError {
        match status {
            StatusCode::NOT_FOUND => SecretError::NotFound(String::new()),
            StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => SecretError::Denied,
            _ => Self::unavailable(),
        }
    }

    fn invalid_response() -> SecretError {
        SecretError::InvalidFormat("Vault response is invalid".into())
    }

    fn invalid_reference() -> SecretError {
        SecretError::InvalidFormat("Vault secret reference is invalid".into())
    }

    fn unavailable() -> SecretError {
        SecretError::Unavailable("Vault is unavailable".into())
    }

    fn validate_auth_credential(secret: &SecretString) -> Result<(), SecretError> {
        if secret.expose().len() > MAX_AUTH_CREDENTIAL_BYTES {
            return Err(SecretError::LimitExceeded {
                limit: "Vault authentication credential bytes".into(),
                measured: secret.expose().len(),
                max: MAX_AUTH_CREDENTIAL_BYTES,
            });
        }
        Ok(())
    }

    fn send_error(error: &SendError, max_response_bytes: usize) -> SecretError {
        match error {
            SendError::Unavailable => Self::unavailable(),
            SendError::ResponseTooLarge(measured) => SecretError::LimitExceeded {
                limit: "Vault response bytes".into(),
                measured: *measured,
                max: max_response_bytes,
            },
        }
    }
}

fn valid_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        && value != "."
        && value != ".."
}

fn valid_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 1_024
        && path.split('/').count() <= 16
        && path.split('/').all(valid_component)
}

fn metadata_version(value: Option<&Value>) -> Option<u64> {
    value
        .and_then(|value| {
            value
                .as_u64()
                .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
        })
        .filter(|version| *version > 0)
}

fn version_is_available(versions: &serde_json::Map<String, Value>, version: u64) -> bool {
    versions.get(&version.to_string()).is_some_and(|metadata| {
        metadata.get("destroyed").and_then(Value::as_bool) != Some(true)
            && metadata
                .get("deletion_time")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
    })
}
