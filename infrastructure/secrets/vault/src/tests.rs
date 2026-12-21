use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration as TimeDuration;
use tokio::net::TcpListener as NetTcpListener;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use axum::routing::any;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::ports::{SecretError, SecretProvider, SecretStorePort, SecretString};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use url::Url;

use crate::{VaultAuthentication, VaultOptions, VaultSecretProvider, VaultSecretStore};

#[derive(Default)]
struct FixtureState {
    reads: AtomicUsize,
    logins: AtomicUsize,
    renewals: AtomicUsize,
    writes: Mutex<HashMap<String, String>>,
}

struct VaultFixture {
    address: String,
    state: Arc<FixtureState>,
    server: JoinHandle<()>,
}

impl VaultFixture {
    async fn start() -> Self {
        let listener = NetTcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind Vault fixture");
        let address = format!(
            "http://{}",
            listener.local_addr().expect("Vault fixture address")
        );
        let state = Arc::new(FixtureState::default());
        let app = Router::new()
            .fallback(any(handle))
            .with_state(Arc::clone(&state));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            address,
            state,
            server,
        }
    }

    fn provider(&self, authentication: VaultAuthentication) -> VaultSecretProvider {
        let options = VaultOptions::new(
            Url::parse(&self.address).expect("Vault URL"),
            "secret",
            authentication,
        );
        VaultSecretProvider::new(options, Arc::new(FixtureCredentials)).expect("Vault provider")
    }

    fn token_provider(&self) -> VaultSecretProvider {
        self.provider(VaultAuthentication::Token {
            token_handle: "env:VAULT_TOKEN".into(),
        })
    }

    fn stop(&self) {
        self.server.abort();
    }
}

struct FixtureCredentials;

#[async_trait::async_trait]
impl SecretProvider for FixtureCredentials {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        match name {
            "env:VAULT_TOKEN" => Ok(SecretString::new("fixture-token")),
            "env:ROLE_ID" => Ok(SecretString::new("fixture-role")),
            "env:SECRET_ID" => Ok(SecretString::new("fixture-secret-id")),
            "env:KUBERNETES_JWT" => Ok(SecretString::new("fixture-service-account-jwt")),
            _ => Err(SecretError::NotFound(String::new())),
        }
    }
}

async fn handle(State(state): State<Arc<FixtureState>>, request: Request<Body>) -> Response<Body> {
    let path = request.uri().path().trim_start_matches("/v1/").to_owned();
    let query = request.uri().query().unwrap_or_default().to_owned();
    let method = request.method().clone();
    let token = request
        .headers()
        .get("x-vault-token")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let body = to_bytes(request.into_body(), 1_048_576)
        .await
        .unwrap_or_default();
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);

    if path == "auth/token/lookup-self" {
        return json_response(
            StatusCode::OK,
            &json!({"data": {"ttl": 3600, "renewable": true}}),
        );
    }
    if path == "auth/approle/login" {
        let login = state.logins.fetch_add(1, Ordering::SeqCst) + 1;
        let (token, lease_duration) = if state.renewals.load(Ordering::SeqCst) > 0 {
            (format!("token-{login}"), 3600)
        } else {
            (format!("token-{login}"), 5)
        };
        return json_response(
            StatusCode::OK,
            &json!({"auth": {"client_token": token, "lease_duration": lease_duration, "renewable": true}}),
        );
    }
    if path == "auth/kubernetes/login" {
        state.logins.fetch_add(1, Ordering::SeqCst);
        return json_response(
            StatusCode::OK,
            &json!({"auth": {"client_token": "kubernetes-token", "lease_duration": 3600, "renewable": true}}),
        );
    }
    if path == "auth/token/renew-self" {
        state.renewals.fetch_add(1, Ordering::SeqCst);
        return json_response(
            StatusCode::OK,
            &json!({"auth": {"client_token": token, "lease_duration": 3600, "renewable": true}}),
        );
    }
    if path == "secret/data/denied" {
        return json_response(StatusCode::FORBIDDEN, &json!({"errors": ["redacted"]}));
    }
    if path == "secret/data/missing" {
        return json_response(StatusCode::NOT_FOUND, &json!({"errors": ["redacted"]}));
    }
    if path == "secret/data/oversized" {
        return json_response(
            StatusCode::OK,
            &json!({"data": {"data": {"value": "x".repeat(1_500)}}}),
        );
    }
    if path == "secret/data/revoked" && token == "token-1" {
        return json_response(StatusCode::FORBIDDEN, &json!({"errors": ["redacted"]}));
    }
    if path.starts_with("secret/data/flektor/idempotency/") && method == "POST" {
        let mut writes = state.writes.lock().await;
        let value = body
            .get("data")
            .and_then(|data| data.get("value"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if writes.contains_key(&path) {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"errors": ["CAS conflict"]}),
            );
        }
        writes.insert(path, value);
        return json_response(StatusCode::OK, &json!({"data": {"version": 1}}));
    }
    if path.starts_with("secret/data/flektor/idempotency/") && method == "GET" {
        let writes = state.writes.lock().await;
        if let Some(value) = writes.get(&path) {
            return json_response(
                StatusCode::OK,
                &json!({"data": {"data": {"value": value}, "metadata": {"version": 1}}}),
            );
        }
    }
    if path == "secret/data/team" && method == "GET" {
        if query == "version=1" || query == "version=2" {
            let value = if query == "version=1" {
                "current-value"
            } else {
                "next-value"
            };
            return json_response(
                StatusCode::OK,
                &json!({"data": {"data": {"api_key": value}, "metadata": {"version": query.trim_start_matches("version=")}}}),
            );
        }
        let read = state.reads.fetch_add(1, Ordering::SeqCst);
        let value = if read == 0 {
            "first-value"
        } else {
            "second-value"
        };
        return json_response(
            StatusCode::OK,
            &json!({"data": {"data": {"api_key": value}, "metadata": {"version": read + 1}}}),
        );
    }
    if path == "secret/metadata/team" && method == "GET" {
        return json_response(
            StatusCode::OK,
            &json!({
                "data": {
                    "custom_metadata": {
                        "flektor_current_version": "1",
                        "flektor_next_version": "2"
                    },
                    "versions": {
                        "1": {"destroyed": false, "deletion_time": ""},
                        "2": {"destroyed": false, "deletion_time": ""}
                    }
                }
            }),
        );
    }
    json_response(StatusCode::NOT_FOUND, &json!({"errors": ["redacted"]}))
}

fn json_response(status: StatusCode, value: &Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&value).expect("serialize fixture"),
        ))
        .expect("fixture response")
}

#[tokio::test]
async fn vault_provider_resolves_without_caching_secret_values() {
    // Arrange
    let fixture = VaultFixture::start().await;
    let provider = fixture.token_provider();

    // Act
    let first = provider
        .resolve("team#api_key")
        .await
        .expect("first secret");
    let second = provider
        .resolve("secret/team#api_key")
        .await
        .expect("second secret");

    // Assert
    assert_eq!(first.expose(), "first-value");
    assert_eq!(second.expose(), "second-value");
    assert_eq!(fixture.state.reads.load(Ordering::SeqCst), 2);
    fixture.stop();
}

#[tokio::test]
async fn rotation_window_exposes_current_and_next_versions() {
    // Arrange
    let fixture = VaultFixture::start().await;
    let provider = fixture.token_provider();
    let window = provider
        .rotation("team#api_key")
        .await
        .expect("metadata rotation window");

    // Act
    let in_flight = provider
        .resolve(&window.current.reference)
        .await
        .expect("current pinned version");
    let next = provider
        .resolve(&window.next.as_ref().expect("next pinned version").reference)
        .await
        .expect("next pinned version resolves");

    // Assert
    assert_eq!(
        window.current.reference,
        "vault:secret/team#api_key?version=1"
    );
    assert_eq!(in_flight.expose(), "current-value");
    assert_eq!(next.expose(), "next-value");
    assert_eq!(in_flight.expose(), "current-value");
    assert!(matches!(
        provider.resolve("team#api_key?version=0").await,
        Err(SecretError::InvalidFormat(_))
    ));
    fixture.stop();
}

#[tokio::test]
async fn vault_provider_maps_missing_and_denied_secrets_to_typed_errors() {
    // Arrange
    let fixture = VaultFixture::start().await;
    let provider = fixture.token_provider();

    // Act
    let missing = provider.resolve("missing#value").await;
    let denied = provider.resolve("denied#value").await;

    // Assert
    assert!(matches!(missing, Err(SecretError::NotFound(_))));
    assert!(matches!(&denied, Err(SecretError::Denied)));
    let denied_error = denied.expect_err("denied path stays redacted").to_string();
    assert!(!denied_error.contains("denied"));
    assert!(!denied_error.contains("redacted"));
    fixture.stop();
}

#[test]
fn errors_and_debug_output_do_not_reveal_tokens_or_secret_paths() {
    // Arrange
    let options = VaultOptions::new(
        Url::parse("https://vault.example").expect("Vault URL"),
        "secret",
        VaultAuthentication::Token {
            token_handle: "env:credential-handle".into(),
        },
    );

    // Act
    let debug = format!("{options:?} {:?}", options.authentication);

    // Assert
    assert!(debug.contains("<redacted>"));
    assert!(debug.contains("<handle>"));
    assert!(!debug.contains("vault.example"));
    assert!(!debug.contains("credential-handle"));
}

#[tokio::test]
async fn vault_provider_rejects_responses_over_the_configured_limit() {
    // Arrange
    let fixture = VaultFixture::start().await;
    let mut options = VaultOptions::new(
        Url::parse(&fixture.address).expect("Vault URL"),
        "secret",
        VaultAuthentication::Token {
            token_handle: "env:VAULT_TOKEN".into(),
        },
    );
    options.max_response_bytes = 1_024;
    options.max_secret_bytes = 512;
    let provider =
        VaultSecretProvider::new(options, Arc::new(FixtureCredentials)).expect("Vault provider");

    // Act
    let result = provider.resolve("oversized#value").await;

    // Assert
    assert!(matches!(result, Err(SecretError::LimitExceeded { .. })));
    fixture.stop();
}

#[tokio::test]
async fn vault_token_is_renewed_and_reauthenticated_after_revocation() {
    // Arrange
    let fixture = VaultFixture::start().await;
    let mut options = VaultOptions::new(
        Url::parse(&fixture.address).expect("Vault URL"),
        "secret",
        VaultAuthentication::AppRole {
            role_id_handle: "env:ROLE_ID".into(),
            secret_id_handle: "env:SECRET_ID".into(),
            mount: "approle".into(),
        },
    );
    options.refresh_before_expiry = TimeDuration::from_secs(5);
    let provider =
        VaultSecretProvider::new(options, Arc::new(FixtureCredentials)).expect("provider");

    // Act
    let revoked = provider.resolve("revoked#value").await;
    let recovered = provider.resolve("team#api_key").await;

    // Assert
    assert!(matches!(revoked, Err(SecretError::NotFound(_))));
    assert!(recovered.is_ok());
    assert!(fixture.state.logins.load(Ordering::SeqCst) >= 2);
    assert!(fixture.state.renewals.load(Ordering::SeqCst) >= 1);
    drop(provider);
    drop(fixture);
}

#[tokio::test]
async fn kubernetes_authentication_exchanges_the_service_account_jwt() {
    // Arrange
    let fixture = VaultFixture::start().await;
    let provider = fixture.provider(VaultAuthentication::Kubernetes {
        role: "flektor-host".into(),
        jwt_handle: "env:KUBERNETES_JWT".into(),
        mount: "kubernetes".into(),
    });

    // Act
    let result = provider.resolve("team#api_key").await;

    // Assert
    assert_eq!(result.expect("secret").expose(), "first-value");
    assert_eq!(fixture.state.logins.load(Ordering::SeqCst), 1);
    fixture.stop();
}

#[tokio::test]
async fn secret_store_put_is_idempotent_by_key_and_conflicts_on_other_content() {
    // Arrange
    let fixture = VaultFixture::start().await;
    let provider = Arc::new(fixture.token_provider());
    let store = VaultSecretStore::new(&provider);
    let context = NodeContext::new();

    // Act
    let first = store
        .put(&context, "request-1", SecretString::new("stored-value"))
        .await
        .expect("first put");
    let repeated = store
        .put(&context, "request-1", SecretString::new("stored-value"))
        .await
        .expect("idempotent put");
    let conflict = store
        .put(&context, "request-1", SecretString::new("different-value"))
        .await;
    let resolved = store
        .resolve(&context, &first)
        .await
        .expect("resolve stored value");

    // Assert
    assert_eq!(first, repeated);
    assert!(matches!(conflict, Err(SecretError::Provider(_))));
    assert_eq!(resolved.expose(), "stored-value");
    fixture.stop();
}

#[tokio::test]
async fn options_reject_invalid_mounts_and_unbounded_requests() {
    // Arrange
    let mut options = VaultOptions::new(
        Url::parse("https://vault.example").expect("Vault URL"),
        "../secret",
        VaultAuthentication::Token {
            token_handle: "env:VAULT_TOKEN".into(),
        },
    );
    options.max_response_bytes = 32_000_000;

    // Act
    let result = options.validate();

    // Assert
    assert!(result.is_err());
}
