use futures::future::join_all as FutureJoinAll;
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;
use std::time::{Duration, SystemTime, SystemTimeError, UNIX_EPOCH};
use tokio::sync::Barrier as SyncBarrier;

use flektor_connector_http_provider::HttpProvider;
use flektor_hosting_testkit::{
    FaultBehavior, FaultyHttpServer, MassCancellationHarness, ProviderFaultKitError,
    RedactionProbe, SeededLatencyProfile,
};
use flektor_http::parse_request_config;
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_FAILED, CancellationContext, CapabilityInvocationContext,
    CapabilityInvocationRequest, CapabilityInvoker, HTTP_GRAPHQL_CAPABILITY,
    HTTP_REQUEST_CAPABILITY, OperatorError, SecretHandleResolver,
};
use serde_json::{Value, json};
use tokio::sync::Semaphore;

struct OAuthSecrets;

impl SecretHandleResolver for OAuthSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        let value = match handle {
            "client-id" => "oauth-client-id-sentinel",
            "client-secret" => "oauth-client-secret-sentinel",
            "token-client-id" => "token-client-id-sentinel",
            "token-client-secret" => "token-client-secret-sentinel",
            _ => return Err(OperatorError::capability_unauthorized(handle)),
        };
        Ok(value.as_bytes().to_vec())
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization == "promotion-org" {
            self.resolve(handle)
        } else {
            Err(OperatorError::capability_unauthorized("secret handle"))
        }
    }
}

struct HttpPromotionFixture;

impl HttpPromotionFixture {
    fn provider() -> Result<Arc<HttpProvider>, OperatorError> {
        Ok(Arc::new(HttpProvider::new([HTTP_REQUEST_CAPABILITY])?))
    }

    fn provider_with_oauth_secrets() -> Result<HttpProvider, OperatorError> {
        Ok(HttpProvider::new([HTTP_REQUEST_CAPABILITY])?.with_secrets(Arc::new(OAuthSecrets)))
    }

    fn request_input(
        server: &FaultyHttpServer,
        path: &str,
        timeout_ms: u64,
        max_bytes: u64,
    ) -> Result<Value, ProviderFaultKitError> {
        Ok(json!({
            "url": server.url(path)?,
            "method": "GET",
            "timeoutMs": timeout_ms,
            "response": {"maxBytes": max_bytes, "artifactThresholdBytes": max_bytes}
        }))
    }

    fn request_invocation(input: Value) -> CapabilityInvocationRequest {
        CapabilityInvocationRequest {
            capability: HTTP_REQUEST_CAPABILITY.into(),
            operation: "request".into(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input,
            context: CapabilityInvocationContext {
                metadata: BTreeMap::from([("organizationId".into(), json!("promotion-org"))]),
                ..CapabilityInvocationContext::default()
            },
        }
    }

    fn graphql_auth_invocation(input: Value) -> CapabilityInvocationRequest {
        CapabilityInvocationRequest {
            capability: HTTP_GRAPHQL_CAPABILITY.into(),
            operation: "graphql".into(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input,
            context: CapabilityInvocationContext {
                metadata: BTreeMap::from([("organizationId".into(), json!("promotion-org"))]),
                ..CapabilityInvocationContext::default()
            },
        }
    }

    fn graphql_provider() -> Result<HttpProvider, OperatorError> {
        HttpProvider::new([HTTP_GRAPHQL_CAPABILITY])
    }

    fn graphql_input(
        server: &FaultyHttpServer,
        path: &str,
        max_bytes: u64,
    ) -> Result<Value, ProviderFaultKitError> {
        Ok(json!({
            "endpoint": server.url(path)?,
            "operationType": "query",
            "document": "query { health }",
            "response": {"maxBytes": max_bytes}
        }))
    }

    fn graphql_invocation(
        server: &FaultyHttpServer,
        path: &str,
        max_bytes: u64,
        deadline_after: Option<Duration>,
    ) -> Result<CapabilityInvocationRequest, Box<dyn Error>> {
        let deadline_unix_ms = deadline_after
            .map(|duration| {
                Ok::<u64, SystemTimeError>(
                    SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64
                        + duration.as_millis() as u64,
                )
            })
            .transpose()?;
        Ok(CapabilityInvocationRequest {
            capability: HTTP_GRAPHQL_CAPABILITY.into(),
            operation: "graphql".into(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input: Self::graphql_input(server, path, max_bytes)?,
            context: CapabilityInvocationContext {
                deadline_unix_ms,
                ..CapabilityInvocationContext::default()
            },
        })
    }
}

#[tokio::test]
async fn response_cut_stall_reset_and_oversize_return_typed_errors() {
    // Arrange
    let server = FaultyHttpServer::start(vec![
        ("/cut".into(), FaultBehavior::CutAfter { bytes: 3 }),
        (
            "/stall".into(),
            FaultBehavior::StallAfter {
                bytes: 1,
                duration: Duration::from_secs(5),
            },
        ),
        ("/reset".into(), FaultBehavior::ResetConnection),
        ("/huge".into(), FaultBehavior::Huge { bytes: 6 }),
        ("/hang".into(), FaultBehavior::HangForever),
    ])
    .await
    .expect("fault server");
    let provider = HttpPromotionFixture::provider().expect("HTTP provider");

    // Act
    let cut = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            HttpPromotionFixture::request_input(&server, "/cut", 500, 8).expect("request input"),
        )
        .await
        .expect_err("truncated response");
    let stalled = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            HttpPromotionFixture::request_input(&server, "/stall", 50, 8).expect("request input"),
        )
        .await
        .expect_err("stalled response deadline");
    let reset = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            HttpPromotionFixture::request_input(&server, "/reset", 500, 8).expect("request input"),
        )
        .await
        .expect_err("closed connection");
    let huge = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            HttpPromotionFixture::request_input(&server, "/huge", 500, 5).expect("request input"),
        )
        .await
        .expect_err("oversized response");
    let hung = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            HttpPromotionFixture::request_input(&server, "/hang", 50, 8).expect("request input"),
        )
        .await
        .expect_err("hung server deadline");

    // Assert
    assert_eq!(cut.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(cut.retryable());
    assert_eq!(stalled.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(stalled.retryable());
    assert_eq!(reset.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(reset.retryable());
    assert_eq!(huge.code, "FLEKTOR.HTTP.RESPONSE_TOO_LARGE");
    assert_eq!(hung.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(hung.retryable());
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn redirect_policy_returns_the_redirect_without_following_it() {
    // Arrange
    let server = FaultyHttpServer::start(vec![
        (
            "/redirect".into(),
            FaultBehavior::Redirect {
                location: "/destination".into(),
            },
        ),
        (
            "/destination".into(),
            FaultBehavior::Respond {
                status: 200,
                body: b"followed".to_vec(),
            },
        ),
    ])
    .await
    .expect("fault server");
    let provider = HttpPromotionFixture::provider().expect("HTTP provider");

    // Act
    let output = provider
        .invoke(
            HTTP_REQUEST_CAPABILITY,
            HttpPromotionFixture::request_input(&server, "/redirect", 500, 64)
                .expect("request input"),
        )
        .await
        .expect("redirect response");
    server.wait_for_requests(1).await;

    // Assert
    assert_eq!(output["statusCode"], 302);
    assert_eq!(server.requests().len(), 1);
    assert_eq!(server.requests()[0].path(), "/redirect");
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn graphql_maps_network_faults_and_bounds_responses() {
    // Arrange
    let server = FaultyHttpServer::start(vec![
        ("/cut".into(), FaultBehavior::CutAfter { bytes: 3 }),
        (
            "/stall".into(),
            FaultBehavior::StallAfter {
                bytes: 1,
                duration: Duration::from_secs(5),
            },
        ),
        ("/hang".into(), FaultBehavior::HangForever),
        ("/reset".into(), FaultBehavior::ResetConnection),
        ("/huge".into(), FaultBehavior::Huge { bytes: 64 }),
        (
            "/redirect".into(),
            FaultBehavior::Redirect {
                location: "/destination".into(),
            },
        ),
        (
            "/destination".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"data":{"health":true}}"#.to_vec(),
            },
        ),
    ])
    .await
    .expect("fault server");
    let provider = HttpPromotionFixture::graphql_provider().expect("GraphQL provider");

    // Act
    let truncated = provider
        .invoke(
            HTTP_GRAPHQL_CAPABILITY,
            HttpPromotionFixture::graphql_input(&server, "/cut", 32).expect("GraphQL input"),
        )
        .await
        .expect_err("truncated GraphQL response");
    let stalled = provider
        .invoke_with_context(
            HttpPromotionFixture::graphql_invocation(
                &server,
                "/stall",
                32,
                Some(Duration::from_millis(50)),
            )
            .expect("stalled GraphQL invocation"),
        )
        .await
        .expect_err("stalled GraphQL response deadline");
    let hung = provider
        .invoke_with_context(
            HttpPromotionFixture::graphql_invocation(
                &server,
                "/hang",
                32,
                Some(Duration::from_millis(50)),
            )
            .expect("hung GraphQL invocation"),
        )
        .await
        .expect_err("hung GraphQL response deadline");
    let reset = provider
        .invoke(
            HTTP_GRAPHQL_CAPABILITY,
            HttpPromotionFixture::graphql_input(&server, "/reset", 32).expect("GraphQL input"),
        )
        .await
        .expect_err("closed GraphQL connection");
    let oversized = provider
        .invoke(
            HTTP_GRAPHQL_CAPABILITY,
            HttpPromotionFixture::graphql_input(&server, "/huge", 32).expect("GraphQL input"),
        )
        .await
        .expect_err("oversized GraphQL response");
    let redirect = provider
        .invoke(
            HTTP_GRAPHQL_CAPABILITY,
            HttpPromotionFixture::graphql_input(&server, "/redirect", 64).expect("GraphQL input"),
        )
        .await
        .expect_err("redirect response is not GraphQL JSON");
    server.wait_for_requests(6).await;

    // Assert
    assert_eq!(truncated.code, "FLEKTOR.HTTP.TRANSPORT");
    assert_eq!(stalled.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(stalled.retryable());
    assert_eq!(hung.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(hung.retryable());
    assert_eq!(reset.code, "FLEKTOR.HTTP.TRANSPORT");
    assert_eq!(oversized.code, "FLEKTOR.HTTP.RESPONSE_TOO_LARGE");
    assert_eq!(redirect.code, CAPABILITY_PROVIDER_FAILED);
    assert_eq!(server.requests().len(), 6);
    assert!(
        server
            .requests()
            .iter()
            .all(|request| request.method() == "POST")
    );
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn mass_cancellation_closes_256_pending_provider_requests() {
    // Arrange
    let server = FaultyHttpServer::start(vec![("/hang".into(), FaultBehavior::HangForever)])
        .await
        .expect("fault server");
    let provider = Arc::new(
        HttpProvider::new([HTTP_REQUEST_CAPABILITY])
            .expect("HTTP provider")
            .with_destination_limits(128, 0),
    );
    let request =
        HttpPromotionFixture::request_input(&server, "/hang", 30_000, 64).expect("request input");
    let harness = MassCancellationHarness::new(256, 0x38_256).expect("cancellation harness");
    let active_requests = Arc::new(Semaphore::new(128));
    let request_permits = Arc::clone(&active_requests);

    // Act
    let report = harness
        .run_with_server(&server, 128, move |_, cancellation: CancellationContext| {
            let provider = Arc::clone(&provider);
            let request = request.clone();
            let active_requests = Arc::clone(&request_permits);
            async move {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => Err(OperatorError::cancelled()),
                    result = async move {
                        let _permit = active_requests.acquire_owned().await.expect("request permits");
                        provider.invoke(HTTP_REQUEST_CAPABILITY, request).await.map(|_| ())
                    } => result,
                }
            }
        })
        .await;

    // Assert
    assert_eq!(report.started, 256);
    assert_eq!(report.cancelled, 256, "{report:?}");
    assert_eq!(report.observed_requests, 128);
    assert_eq!(report.failed, 0);
    assert!(report.is_clean());
    assert_eq!(active_requests.available_permits(), 128);
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn provider_diagnostics_do_not_expose_authentication_sentinels() {
    // Arrange
    let server = FaultyHttpServer::start(vec![
        (
            "/token".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"access_token":"oauth-access-token-sentinel"}"#.to_vec(),
            },
        ),
        ("/protected".into(), FaultBehavior::ResetConnection),
    ])
    .await
    .expect("fault server");
    let provider = HttpPromotionFixture::provider_with_oauth_secrets()
        .expect("HTTP provider with OAuth secrets");
    let probe = RedactionProbe::new([
        "oauth-client-id-sentinel",
        "oauth-client-secret-sentinel",
        "oauth-access-token-sentinel",
    ]);
    let mut request =
        HttpPromotionFixture::request_input(&server, "/protected", 500, 64).expect("request input");
    request["auth"] = json!({
        "grantType": "client_credentials",
        "tokenUrl": server.url("/token").expect("token route URL"),
        "clientId": "@secret.client-id",
        "clientSecret": "@secret.client-secret"
    });

    // Act
    let error = provider
        .invoke_with_context(HttpPromotionFixture::request_invocation(request))
        .await
        .expect_err("closed connection");
    let diagnostic = probe.assert_absent(&error);
    let display = probe.assert_absent(&error.to_string());
    let request_metadata = probe.assert_absent(&server.requests());
    let logs = probe.capture_logs(|| {
        vec![
            format!("provider failure: {error}"),
            format!("provider failure: {error:?}"),
        ]
    });

    // Assert
    assert_eq!(error.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(diagnostic.is_ok());
    assert!(display.is_ok());
    assert!(request_metadata.is_ok());
    assert!(logs.is_ok());
    assert_eq!(server.requests().len(), 2);
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn oauth_token_cache_reuses_tokens_and_invalidates_after_unauthorized() {
    let server = FaultyHttpServer::start(vec![
        (
            "/token".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"access_token":"oauth-access-token-sentinel","expires_in":3600}"#
                    .to_vec(),
            },
        ),
        (
            "/protected".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"ok":true}"#.to_vec(),
            },
        ),
        (
            "/unauthorized".into(),
            FaultBehavior::Respond {
                status: 401,
                body: br#"{"error":"unauthorized"}"#.to_vec(),
            },
        ),
    ])
    .await
    .expect("fault server");

    let provider = HttpPromotionFixture::provider_with_oauth_secrets().expect("provider");
    let mut cached_request = HttpPromotionFixture::request_input(&server, "/protected", 500, 64)
        .expect("protected request");
    cached_request["auth"] = json!({
        "type": "oauth2",
        "grantType": "client_credentials",
        "tokenUrl": server.url("/token").expect("token URL"),
        "clientId": "@secret.client-id",
        "clientSecret": "@secret.client-secret"
    });
    provider
        .invoke_with_context(HttpPromotionFixture::request_invocation(
            cached_request.clone(),
        ))
        .await
        .expect("first protected request");
    provider
        .invoke_with_context(HttpPromotionFixture::request_invocation(cached_request))
        .await
        .expect("second protected request");
    server.wait_for_requests(3).await;
    let cached_requests = server.requests();
    let cached_paths = cached_requests
        .iter()
        .map(|request| request.path())
        .collect::<Vec<_>>();
    assert_eq!(cached_paths, ["/token", "/protected", "/protected"]);

    let provider = HttpPromotionFixture::provider_with_oauth_secrets().expect("provider");
    let mut invalidating_request =
        HttpPromotionFixture::request_input(&server, "/unauthorized", 500, 64)
            .expect("unauthorized request");
    invalidating_request["auth"] = json!({
        "type": "oauth2",
        "grantType": "client_credentials",
        "tokenUrl": server.url("/token").expect("token URL"),
        "clientId": "@secret.client-id",
        "clientSecret": "@secret.client-secret",
        "invalidateOnUnauthorized": true
    });
    provider
        .invoke_with_context(HttpPromotionFixture::request_invocation(
            invalidating_request.clone(),
        ))
        .await
        .expect("first unauthorized response");
    provider
        .invoke_with_context(HttpPromotionFixture::request_invocation(
            invalidating_request,
        ))
        .await
        .expect("second unauthorized response");
    server.wait_for_requests(7).await;
    let requests = server.requests();
    let paths = requests
        .iter()
        .map(|request| request.path())
        .collect::<Vec<_>>();

    assert_eq!(
        paths,
        [
            "/token",
            "/protected",
            "/protected",
            "/token",
            "/unauthorized",
            "/token",
            "/unauthorized"
        ]
    );
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn token_exchange_coalesces_concurrent_calls_and_invalidates_after_unauthorized() {
    let token_body =
        br#"{"access_token":"token-exchange-access-token-sentinel","expires_in":3600}"#.to_vec();
    let server = FaultyHttpServer::start(vec![
        (
            "/token".into(),
            FaultBehavior::RespondWithSeededLatency {
                status: 200,
                body: token_body,
                profile: SeededLatencyProfile::new(
                    91,
                    Duration::from_millis(150),
                    Duration::from_millis(150),
                    Duration::from_millis(150),
                )
                .expect("fixed token latency"),
            },
        ),
        (
            "/protected".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"ok":true}"#.to_vec(),
            },
        ),
        (
            "/unauthorized".into(),
            FaultBehavior::Respond {
                status: 401,
                body: br#"{"error":"unauthorized"}"#.to_vec(),
            },
        ),
    ])
    .await
    .expect("fault server");
    let provider = Arc::new(HttpPromotionFixture::provider_with_oauth_secrets().expect("provider"));
    let mut input =
        HttpPromotionFixture::request_input(&server, "/protected", 5000, 64).expect("request");
    input["auth"] = json!({
        "type": "token_exchange",
        "request": {
            "method": "POST",
            "url": server.url("/token").expect("token URL"),
            "body": {
                "kind": "json",
                "value": {
                    "client_id": {"secretHandle": "token-client-id"},
                    "client_secret": {"secretHandle": "token-client-secret"},
                    "grant_type": "client_credentials"
                }
            }
        },
        "response": {
            "tokenPointer": "/access_token",
            "expiresFrom": "expiresIn",
            "expiresInPointer": "/expires_in"
        },
        "apply": {"header": "X-Service-Token", "prefix": "Token "},
        "cache": {"enabled": true, "namespace": "promotion"},
        "tokenTimeoutMs": 5000
    });
    parse_request_config(&input.clone()).unwrap_or_else(|error| {
        panic!(
            "token exchange request configuration failed: {}",
            error.message
        )
    });
    let barrier = Arc::new(SyncBarrier::new(100));
    let tasks = (0..100)
        .map(|_| {
            let provider = Arc::clone(&provider);
            let barrier = Arc::clone(&barrier);
            let input = input.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                provider
                    .invoke_with_context(HttpPromotionFixture::request_invocation(input))
                    .await
            })
        })
        .collect::<Vec<_>>();
    let results = FutureJoinAll(tasks).await;
    assert!(results.into_iter().all(|result| {
        result.is_ok_and(|result| {
            result.is_ok_and(|value| {
                !value
                    .to_string()
                    .contains("token-exchange-access-token-sentinel")
            })
        })
    }));
    server.wait_for_requests(101).await;
    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path() == "/token")
            .count(),
        1
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path() == "/protected")
            .count(),
        100
    );

    let mut unauthorized = HttpPromotionFixture::request_input(&server, "/unauthorized", 5000, 64)
        .expect("unauthorized request");
    unauthorized["auth"] = input["auth"].clone();
    unauthorized["auth"]["invalidateOnUnauthorized"] = json!(true);
    for _ in 0..2 {
        provider
            .invoke_with_context(HttpPromotionFixture::request_invocation(
                unauthorized.clone(),
            ))
            .await
            .expect("401 response envelope");
    }
    server.wait_for_requests(104).await;
    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path() == "/token")
            .count(),
        2
    );
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn token_exchange_faults_are_typed_and_never_expose_secrets() {
    let server = FaultyHttpServer::start(vec![
        (
            "/status".into(),
            FaultBehavior::Respond {
                status: 400,
                body: br#"{"error":"failure"}"#.to_vec(),
            },
        ),
        (
            "/invalid-json".into(),
            FaultBehavior::Respond {
                status: 200,
                body: b"{".to_vec(),
            },
        ),
        (
            "/missing-token".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"other":"value"}"#.to_vec(),
            },
        ),
        ("/large".into(), FaultBehavior::Huge { bytes: 1024 }),
        (
            "/redacted".into(),
            FaultBehavior::Respond {
                status: 200,
                body:
                    br#"{"access_token":"token-exchange-access-token-sentinel","expires_in":3600}"#
                        .to_vec(),
            },
        ),
        ("/protected".into(), FaultBehavior::ResetConnection),
    ])
    .await
    .expect("fault server");
    let provider = HttpPromotionFixture::provider_with_oauth_secrets().expect("provider");
    let sentinel_probe = RedactionProbe::new([
        "token-client-id-sentinel",
        "token-client-secret-sentinel",
        "token-exchange-access-token-sentinel",
    ]);
    for (path, expected_code) in [
        ("/status", "FLEKTOR.HTTP.TOKEN_EXCHANGE_STATUS"),
        ("/invalid-json", "FLEKTOR.HTTP.TOKEN_EXCHANGE_RESPONSE"),
        ("/missing-token", "FLEKTOR.HTTP.TOKEN_EXCHANGE_RESPONSE"),
        ("/large", "FLEKTOR.HTTP.OAUTH_RESPONSE_TOO_LARGE"),
    ] {
        let mut request = HttpPromotionFixture::request_input(&server, "/protected", 1000, 64)
            .expect("protected request");
        request["auth"] = json!({
            "type": "token_exchange",
            "request": {
                "method": "POST",
                "url": server.url(path).expect("token endpoint"),
                "body": {
                    "kind": "json",
                    "value": {
                        "client_id": {"secretHandle": "token-client-id"},
                        "client_secret": {"secretHandle": "token-client-secret"}
                    }
                }
            },
            "response": {
                "tokenPointer": "/access_token",
                "expiresFrom": "expiresIn",
                "expiresInPointer": "/expires_in"
            },
            "tokenTimeoutMs": 1000,
            "tokenResponseMaxBytes": 64
        });
        parse_request_config(&request.clone()).unwrap_or_else(|error| {
            panic!(
                "token exchange request configuration failed: {}",
                error.message
            )
        });
        let error = provider
            .invoke_with_context(HttpPromotionFixture::request_invocation(request))
            .await
            .expect_err("token endpoint fault");
        assert_eq!(error.code, expected_code);
        assert!(sentinel_probe.assert_absent(&error).is_ok());
        assert!(sentinel_probe.assert_absent(&error.to_string()).is_ok());
    }

    let mut request = HttpPromotionFixture::request_input(&server, "/protected", 1000, 64)
        .expect("protected request");
    request["auth"] = json!({
        "type": "token_exchange",
        "request": {
            "method": "POST",
            "url": server.url("/redacted").expect("token endpoint"),
            "body": {
                "kind": "json",
                "value": {
                    "client_id": {"secretHandle": "token-client-id"},
                    "client_secret": {"secretHandle": "token-client-secret"}
                }
            }
        },
        "response": {
            "tokenPointer": "/access_token",
            "expiresFrom": "expiresIn",
            "expiresInPointer": "/expires_in"
        }
    });
    let error = provider
        .invoke_with_context(HttpPromotionFixture::request_invocation(request))
        .await
        .expect_err("protected endpoint reset");
    let logs = sentinel_probe.capture_logs(|| {
        vec![
            format!("provider failure: {error}"),
            format!("provider failure: {error:?}"),
        ]
    });
    assert_eq!(error.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(sentinel_probe.assert_absent(&error).is_ok());
    assert!(sentinel_probe.assert_absent(&error.to_string()).is_ok());
    assert!(logs.is_ok());
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn token_exchange_form_body_and_rfc3339_expiry_are_supported() {
    let server = FaultyHttpServer::start(vec![
        (
            "/form-token".into(),
            FaultBehavior::Respond {
                status: 200,
                body:
                    br#"{"access_token":"form-token-sentinel","expires_at":"2099-01-01T00:00:00Z"}"#
                        .to_vec(),
            },
        ),
        (
            "/protected".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"ok":true}"#.to_vec(),
            },
        ),
    ])
    .await
    .expect("fault server");
    let provider = HttpPromotionFixture::provider_with_oauth_secrets().expect("provider");
    let mut request = HttpPromotionFixture::request_input(&server, "/protected", 1000, 64)
        .expect("protected request");
    request["auth"] = json!({
        "type": "token_exchange",
        "request": {
            "method": "POST",
            "url": server.url("/form-token").expect("form token endpoint"),
            "body": {
                "kind": "form",
                "value": {
                    "client_id": {"secretHandle": "token-client-id"},
                    "client_secret": {"secretHandle": "token-client-secret"},
                    "grant_type": "client_credentials"
                }
            }
        },
        "response": {
            "tokenPointer": "/access_token",
            "expiresFrom": "expiresAt",
            "expiresAtPointer": "/expires_at"
        },
        "apply": {"header": "X-Form-Token", "prefix": "Token "},
        "refreshSkewSeconds": 60
    });

    let result = provider
        .invoke_with_context(HttpPromotionFixture::request_invocation(request))
        .await
        .expect("form token request succeeds");

    assert!(!result.to_string().contains("form-token-sentinel"));
    server.wait_for_requests(2).await;
    assert_eq!(
        server
            .requests()
            .iter()
            .map(|request| request.path())
            .collect::<Vec<_>>(),
        ["/form-token", "/protected"]
    );
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn graphql_diagnostics_do_not_expose_authentication_sentinels() {
    // Arrange
    let server = FaultyHttpServer::start(vec![
        (
            "/token".into(),
            FaultBehavior::Respond {
                status: 200,
                body: br#"{"access_token":"oauth-access-token-sentinel"}"#.to_vec(),
            },
        ),
        ("/protected".into(), FaultBehavior::ResetConnection),
    ])
    .await
    .expect("fault server");
    let provider = HttpPromotionFixture::graphql_provider()
        .expect("GraphQL provider")
        .with_secrets(Arc::new(OAuthSecrets));
    let probe = RedactionProbe::new([
        "oauth-client-id-sentinel",
        "oauth-client-secret-sentinel",
        "oauth-access-token-sentinel",
    ]);
    let mut request =
        HttpPromotionFixture::graphql_input(&server, "/protected", 64).expect("GraphQL input");
    request["auth"] = json!({
        "grantType": "client_credentials",
        "tokenUrl": server.url("/token").expect("token route URL"),
        "clientId": "@secret.client-id",
        "clientSecret": "@secret.client-secret"
    });

    // Act
    let error = provider
        .invoke_with_context(HttpPromotionFixture::graphql_auth_invocation(request))
        .await
        .expect_err("closed GraphQL connection");
    let diagnostic = probe.assert_absent(&error);
    let display = probe.assert_absent(&error.to_string());
    let request_metadata = probe.assert_absent(&server.requests());
    let logs = probe.capture_logs(|| {
        vec![
            format!("provider failure: {error}"),
            format!("provider failure: {error:?}"),
        ]
    });

    // Assert
    assert_eq!(error.code, "FLEKTOR.HTTP.TRANSPORT");
    assert!(diagnostic.is_ok());
    assert!(display.is_ok());
    assert!(request_metadata.is_ok());
    assert!(logs.is_ok());
    assert_eq!(server.requests().len(), 2);
    server.shutdown().await.expect("shutdown");
}
