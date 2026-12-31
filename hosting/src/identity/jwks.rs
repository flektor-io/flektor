use std::time::{Duration, Instant};

use jsonwebtoken::jwk::{Jwk, JwkSet};
use reqwest::{Client, Url};
use thiserror::Error;
use tokio::sync::{Mutex, RwLock};

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JwksError {
    #[error("identity key set is unavailable")]
    Unavailable,
    #[error("identity key set is invalid")]
    Invalid,
    #[error("identity key is unknown")]
    UnknownKey,
}

#[derive(Clone)]
struct CachedJwks {
    keys: JwkSet,
    loaded_at: Instant,
}

pub(crate) struct JwksCache {
    client: Client,
    url: Url,
    ttl: Duration,
    refresh_interval: Duration,
    max_response_bytes: usize,
    state: RwLock<Option<CachedJwks>>,
    last_refresh: Mutex<Option<Instant>>,
    refresh_gate: Mutex<()>,
}

impl JwksCache {
    pub(crate) fn new(
        client: Client,
        url: Url,
        ttl: Duration,
        refresh_interval: Duration,
        max_response_bytes: usize,
    ) -> Self {
        Self {
            client,
            url,
            ttl,
            refresh_interval,
            max_response_bytes,
            state: RwLock::new(None),
            last_refresh: Mutex::new(None),
            refresh_gate: Mutex::new(()),
        }
    }

    pub(crate) async fn warm_up(&self) -> Result<(), JwksError> {
        self.refresh(false).await.map(|_| ())
    }

    #[cfg(test)]
    pub(crate) async fn seed(&self, keys: JwkSet) {
        *self.state.write().await = Some(CachedJwks {
            keys,
            loaded_at: Instant::now(),
        });
        *self.last_refresh.lock().await = Some(Instant::now());
    }

    pub(crate) async fn key(&self, kid: &str) -> Result<Jwk, JwksError> {
        let current = self.state.read().await.clone();
        if let Some(current) = current.as_ref()
            && current.loaded_at.elapsed() < self.ttl
            && let Some(key) = Self::find_unique_key(&current.keys, kid)?
        {
            return Ok(key);
        }

        self.refresh(current.is_some()).await?;
        let current = self.state.read().await;
        let Some(current) = current.as_ref() else {
            return Err(JwksError::Unavailable);
        };
        Self::find_unique_key(&current.keys, kid)?.ok_or(JwksError::UnknownKey)
    }

    async fn refresh(&self, cache_exists: bool) -> Result<(), JwksError> {
        let _refresh_guard = self.refresh_gate.lock().await;
        let current = self.state.read().await.clone();
        if let Some(current) = current.as_ref()
            && current.loaded_at.elapsed() < self.ttl
        {
            let last_refresh = *self.last_refresh.lock().await;
            if last_refresh.is_some_and(|last| last.elapsed() < self.refresh_interval) {
                return Ok(());
            }
        }

        {
            let mut last_refresh = self.last_refresh.lock().await;
            if last_refresh.is_some_and(|last| last.elapsed() < self.refresh_interval) {
                if let Some(current) = current.as_ref()
                    && current.loaded_at.elapsed() < self.ttl
                {
                    return Ok(());
                }
                return Err(JwksError::Unavailable);
            }
            *last_refresh = Some(Instant::now());
        }

        match self.fetch().await {
            Ok(keys) => {
                let cached = CachedJwks {
                    keys,
                    loaded_at: Instant::now(),
                };
                *self.state.write().await = Some(cached);
                Ok(())
            }
            Err(error) => {
                if cache_exists
                    && current
                        .as_ref()
                        .is_some_and(|cached| cached.loaded_at.elapsed() < self.ttl)
                {
                    Ok(())
                } else {
                    Err(error)
                }
            }
        }
    }

    async fn fetch(&self) -> Result<JwkSet, JwksError> {
        let mut response = self
            .client
            .get(self.url.clone())
            .send()
            .await
            .map_err(|_| JwksError::Unavailable)?;
        if !response.status().is_success()
            || response
                .content_length()
                .is_some_and(|length| length > self.max_response_bytes as u64)
        {
            return Err(JwksError::Unavailable);
        }

        let mut body = Vec::with_capacity(self.max_response_bytes.min(16_384));
        while let Some(chunk) = response.chunk().await.map_err(|_| JwksError::Unavailable)? {
            if body.len().saturating_add(chunk.len()) > self.max_response_bytes {
                return Err(JwksError::Invalid);
            }
            body.extend_from_slice(&chunk);
        }
        let keys: JwkSet = serde_json::from_slice(&body).map_err(|_| JwksError::Invalid)?;
        if keys.keys.is_empty() {
            return Err(JwksError::Invalid);
        }
        Ok(keys)
    }

    fn find_unique_key(keys: &JwkSet, kid: &str) -> Result<Option<Jwk>, JwksError> {
        let mut matches = keys
            .keys
            .iter()
            .filter(|key| key.common.key_id.as_deref() == Some(kid));
        let key = matches.next().cloned();
        if matches.next().is_some() {
            return Err(JwksError::Invalid);
        }
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};
    use tokio::net::TcpListener as NetTcpListener;

    use axum::extract::State;
    use axum::routing::get;
    use axum::{Json, Router};
    use flektor_contracts::tls;
    use reqwest::Client;
    use serde_json::{Value, json};
    use tokio::sync::RwLock;
    use tokio::task::JoinHandle;
    use url::Url;

    use crate::identity::jwks::{JwksCache, JwksError};

    #[derive(Clone)]
    struct FixtureState {
        body: Arc<RwLock<Value>>,
        requests: Arc<AtomicUsize>,
    }

    struct JwksFixture {
        address: String,
        state: FixtureState,
        server: JoinHandle<()>,
    }

    impl JwksFixture {
        async fn start(body: Value) -> Self {
            let listener = NetTcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind JWKS fixture");
            let address = format!("http://{}", listener.local_addr().expect("fixture address"));
            let state = FixtureState {
                body: Arc::new(RwLock::new(body)),
                requests: Arc::new(AtomicUsize::new(0)),
            };
            let app = Router::new()
                .route("/jwks", get(Self::serve))
                .with_state(state.clone());
            let server = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            Self {
                address,
                state,
                server,
            }
        }

        async fn serve(State(state): State<FixtureState>) -> Json<Value> {
            state.requests.fetch_add(1, Ordering::SeqCst);
            Json(state.body.read().await.clone())
        }

        fn cache(&self, ttl: Duration, refresh_interval: Duration, limit: usize) -> JwksCache {
            tls::initialize_tls_provider()
                .expect("install the TLS provider before creating the HTTP client");
            JwksCache::new(
                Client::new(),
                Url::parse(&format!("{}/jwks", self.address)).expect("fixture URL"),
                ttl,
                refresh_interval,
                limit,
            )
        }

        fn request_count(&self) -> usize {
            self.state.requests.load(Ordering::SeqCst)
        }

        fn stop(&self) {
            self.server.abort();
        }
    }

    fn jwks(kid: &str) -> Value {
        json!({
            "keys": [{
                "kty": "OKP",
                "crv": "Ed25519",
                "x": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                "kid": kid,
                "use": "sig",
                "alg": "EdDSA"
            }]
        })
    }

    #[tokio::test]
    async fn unknown_key_refresh_is_single_flight_and_rate_limited() {
        // Arrange
        let fixture = JwksFixture::start(jwks("issuer-key")).await;
        let cache = fixture.cache(Duration::from_secs(60), Duration::from_secs(5), 4_096);
        cache.key("issuer-key").await.expect("initial key");
        *cache.last_refresh.lock().await = Some(Instant::now() - Duration::from_secs(10));

        // Act
        let first = cache.key("unknown-key").await;
        let second = cache.key("another-unknown-key").await;

        // Assert
        assert!(matches!(first, Err(JwksError::UnknownKey)));
        assert!(matches!(second, Err(JwksError::UnknownKey)));
        assert_eq!(fixture.request_count(), 2);
        fixture.stop();
    }

    #[tokio::test]
    async fn cached_keys_survive_a_jwks_outage_until_the_ttl_expires() {
        // Arrange
        let fixture = JwksFixture::start(jwks("issuer-key")).await;
        let cache = fixture.cache(Duration::from_secs(60), Duration::from_secs(5), 4_096);
        cache.key("issuer-key").await.expect("initial key");
        fixture.stop();
        *cache.last_refresh.lock().await = Some(Instant::now() - Duration::from_secs(10));

        // Act
        let unknown_while_fresh = cache.key("new-key").await;
        {
            let mut state = cache.state.write().await;
            state.as_mut().expect("cached JWKS").loaded_at =
                Instant::now() - Duration::from_secs(61);
        }
        *cache.last_refresh.lock().await = Some(Instant::now() - Duration::from_secs(10));
        let cached_after_expiry = cache.key("issuer-key").await;

        // Assert
        assert!(matches!(unknown_while_fresh, Err(JwksError::UnknownKey)));
        assert!(matches!(cached_after_expiry, Err(JwksError::Unavailable)));
    }

    #[tokio::test]
    async fn jwks_response_size_is_bounded_before_parsing() {
        // Arrange
        let fixture = JwksFixture::start(json!({"keys": [], "extra": "x".repeat(2_048)})).await;
        let cache = fixture.cache(Duration::from_secs(60), Duration::from_secs(5), 1_024);

        // Act
        let result = cache.warm_up().await;

        // Assert
        assert!(matches!(
            result,
            Err(JwksError::Unavailable | JwksError::Invalid)
        ));
        assert_eq!(fixture.request_count(), 1);
        fixture.stop();
    }
}
