#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::sync::Arc;
use std::time::Duration as TimeDuration;

use flektor_connector_s3_provider::AwsS3Provider;
use flektor_hosting_testkit::{
    FaultBehavior, FaultyHttpServer, FixtureS3Server, MassCancellationHarness, RedactionProbe,
    S3FixtureCredentials,
};
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_FAILED, CancellationContext, CapabilityInvocationContext,
    CapabilityInvocationRequest, CapabilityInvoker, OperatorError, S3_TRANSFER_CAPABILITY,
    SecretHandleResolver,
};
use serde_json::{Value, json};
use tokio::sync::Semaphore;

const S3_ACCESS_KEY: &str = "s3-access-key-sentinel";
const S3_SECRET_KEY: &str = "s3-secret-key-sentinel";

struct TestSecrets;

impl SecretHandleResolver for TestSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        let value = match handle {
            "access-key" => S3_ACCESS_KEY,
            "secret-key" => S3_SECRET_KEY,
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

struct WrongS3Secrets;

impl SecretHandleResolver for WrongS3Secrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        let value = match handle {
            "access-key" => "wrong-access-key",
            "secret-key" => "wrong-secret-key",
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

struct S3PromotionInvoker(Arc<AwsS3Provider>);

impl S3PromotionInvoker {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.0
            .invoke_with_context(CapabilityInvocationRequest {
                capability: capability.into(),
                operation: "transfer".into(),
                descriptor_digest: String::new(),
                request_schema_digest: String::new(),
                response_schema_digest: String::new(),
                input,
                context: CapabilityInvocationContext {
                    metadata: [("organizationId".into(), json!("promotion-org"))]
                        .into_iter()
                        .collect(),
                    ..CapabilityInvocationContext::default()
                },
            })
            .await
    }
}

struct S3PromotionFixture;

impl S3PromotionFixture {
    fn provider() -> Result<Arc<S3PromotionInvoker>, OperatorError> {
        let provider =
            AwsS3Provider::new([S3_TRANSFER_CAPABILITY])?.with_secrets(Arc::new(TestSecrets));
        Ok(Arc::new(S3PromotionInvoker(Arc::new(provider))))
    }

    fn input(server: &FaultyHttpServer, timeout_ms: u64, max_bytes: usize) -> Value {
        json!({
            "bucket": "bucket",
            "key": "object.txt",
            "endpoint": format!("http://{}", server.address()),
            "accessKeyId": "@secret.access-key",
            "secretAccessKey": "@secret.secret-key",
            "maxBytes": max_bytes,
            "timeoutMs": timeout_ms
        })
    }

    fn route() -> String {
        "/bucket/object.txt".into()
    }

    fn fixture_input(endpoint: &str, max_bytes: usize) -> Value {
        json!({
            "bucket": "bucket",
            "key": "object.txt",
            "endpoint": endpoint,
            "accessKeyId": "@secret.access-key",
            "secretAccessKey": "@secret.secret-key",
            "maxBytes": max_bytes,
            "timeoutMs": 500
        })
    }

    fn fixture_credentials() -> S3FixtureCredentials {
        S3FixtureCredentials::new(S3_ACCESS_KEY, S3_SECRET_KEY).expect("fixture credentials")
    }
}

#[tokio::test]
async fn fixture_s3_get_returns_the_exact_object_and_enforces_the_read_limit() {
    // Arrange
    let server = FixtureS3Server::start(S3PromotionFixture::fixture_credentials())
        .await
        .expect("S3 fixture");
    server
        .set_object("bucket", "object.txt", b"exact".to_vec())
        .expect("seed object");
    let provider = S3PromotionFixture::provider().expect("S3 provider");
    let endpoint = server.endpoint();

    // Act
    let exact_input = S3PromotionFixture::fixture_input(&endpoint, 5);
    let exact = provider
        .invoke(S3_TRANSFER_CAPABILITY, exact_input.clone())
        .await
        .expect("exact GET");
    let redelivered = provider
        .invoke(S3_TRANSFER_CAPABILITY, exact_input)
        .await
        .expect("idempotent GET redelivery");
    let too_large = provider
        .invoke(
            S3_TRANSFER_CAPABILITY,
            S3PromotionFixture::fixture_input(&endpoint, 4),
        )
        .await
        .expect_err("oversized GET");
    server.wait_for_requests(3).await;

    // Assert
    assert_eq!(exact["body"], "exact");
    assert_eq!(exact["bytes"], 5);
    assert_eq!(redelivered, exact);
    assert_eq!(too_large.code, "FLEKTOR.S3.PAYLOAD_TOO_LARGE");
    assert_eq!(server.requests().len(), 3);
    assert!(
        server
            .requests()
            .iter()
            .all(|request| request.method() == "GET")
    );
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn fixture_s3_put_validates_sigv4_and_reinvocation_preserves_digest_and_state() {
    // Arrange
    let server = FixtureS3Server::start(S3PromotionFixture::fixture_credentials())
        .await
        .expect("S3 fixture");
    let provider = S3PromotionFixture::provider().expect("S3 provider");
    let endpoint = server.endpoint();
    let mut input = S3PromotionFixture::fixture_input(&endpoint, 32);
    input["body"] = json!("payload");

    // Act
    let first = provider
        .invoke(S3_TRANSFER_CAPABILITY, input.clone())
        .await
        .expect("first PUT");
    let second = provider
        .invoke(S3_TRANSFER_CAPABILITY, input)
        .await
        .expect("repeated PUT");
    server.wait_for_requests(2).await;

    // Assert
    assert_eq!(first["digest"], second["digest"]);
    assert_eq!(first["bytes"], 7);
    assert_eq!(
        server.objects().get("/bucket/object.txt"),
        Some(&b"payload".to_vec())
    );
    assert_eq!(server.requests().len(), 2);
    assert!(
        server
            .requests()
            .iter()
            .all(|request| request.method() == "PUT")
    );
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn fixture_s3_rejects_wrong_credentials_without_mutating_objects() {
    // Arrange
    let server = FixtureS3Server::start(S3PromotionFixture::fixture_credentials())
        .await
        .expect("S3 fixture");
    let provider = Arc::new(S3PromotionInvoker(Arc::new(
        AwsS3Provider::new([S3_TRANSFER_CAPABILITY])
            .expect("S3 provider")
            .with_secrets(Arc::new(WrongS3Secrets)),
    )));
    let mut input = S3PromotionFixture::fixture_input(&server.endpoint(), 32);
    input["body"] = json!("payload");

    // Act
    let error = provider
        .invoke(S3_TRANSFER_CAPABILITY, input)
        .await
        .expect_err("wrong credentials");
    server.wait_for_requests(1).await;

    // Assert
    assert_eq!(error.code, CAPABILITY_PROVIDER_FAILED);
    assert!(!error.message.contains("wrong-access-key"));
    assert!(!error.message.contains("wrong-secret-key"));
    assert!(server.objects().is_empty());
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn get_truncation_deadline_reset_redirect_and_oversize_are_typed() {
    // Arrange
    let object_route = S3PromotionFixture::route();
    let server = FaultyHttpServer::start(vec![(
        object_route.clone(),
        FaultBehavior::CutAfter { bytes: 3 },
    )])
    .await
    .expect("fault server");
    let provider = S3PromotionFixture::provider().expect("S3 provider");

    // Act
    let truncated = provider
        .invoke(
            S3_TRANSFER_CAPABILITY,
            S3PromotionFixture::input(&server, 500, 8),
        )
        .await
        .expect_err("truncated GET");
    let timeout_server =
        FaultyHttpServer::start(vec![(object_route.clone(), FaultBehavior::HangForever)])
            .await
            .expect("stall server");
    let timed_out = provider
        .invoke(
            S3_TRANSFER_CAPABILITY,
            S3PromotionFixture::input(&timeout_server, 50, 8),
        )
        .await
        .expect_err("GET deadline");
    let slow_server = FaultyHttpServer::start(vec![(
        object_route.clone(),
        FaultBehavior::StallAfter {
            bytes: 1,
            duration: TimeDuration::from_secs(5),
        },
    )])
    .await
    .expect("slow server");
    let slow = provider
        .invoke(
            S3_TRANSFER_CAPABILITY,
            S3PromotionFixture::input(&slow_server, 50, 8),
        )
        .await
        .expect_err("stalled GET deadline");
    let reset_server =
        FaultyHttpServer::start(vec![(object_route.clone(), FaultBehavior::ResetConnection)])
            .await
            .expect("reset server");
    let reset = provider
        .invoke(
            S3_TRANSFER_CAPABILITY,
            S3PromotionFixture::input(&reset_server, 500, 8),
        )
        .await
        .expect_err("closed GET connection");
    let redirect_server = FaultyHttpServer::start(vec![(
        object_route.clone(),
        FaultBehavior::Redirect {
            location: "/other".into(),
        },
    )])
    .await
    .expect("redirect server");
    let redirect = provider
        .invoke(
            S3_TRANSFER_CAPABILITY,
            S3PromotionFixture::input(&redirect_server, 500, 8),
        )
        .await
        .expect_err("redirect response");
    redirect_server.wait_for_requests(1).await;
    let huge_server = FaultyHttpServer::start(vec![(
        object_route.clone(),
        FaultBehavior::Huge { bytes: 6 },
    )])
    .await
    .expect("oversized server");
    let oversized = provider
        .invoke(
            S3_TRANSFER_CAPABILITY,
            S3PromotionFixture::input(&huge_server, 500, 5),
        )
        .await
        .expect_err("oversized GET");

    // Assert
    assert_eq!(truncated.code, CAPABILITY_PROVIDER_FAILED);
    assert_eq!(timed_out.code, CAPABILITY_PROVIDER_FAILED);
    assert!(timed_out.retryable());
    assert_eq!(slow.code, CAPABILITY_PROVIDER_FAILED);
    assert!(slow.retryable());
    assert_eq!(reset.code, CAPABILITY_PROVIDER_FAILED);
    assert_eq!(redirect.code, CAPABILITY_PROVIDER_FAILED);
    assert_eq!(redirect_server.requests().len(), 1);
    assert_eq!(oversized.code, "FLEKTOR.S3.PAYLOAD_TOO_LARGE");
    server.shutdown().await.expect("shutdown");
    timeout_server.shutdown().await.expect("shutdown");
    slow_server.shutdown().await.expect("shutdown");
    reset_server.shutdown().await.expect("shutdown");
    redirect_server.shutdown().await.expect("shutdown");
    huge_server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn put_peer_close_is_retryable_and_preserves_the_same_request() {
    // Arrange
    let object_route = S3PromotionFixture::route();
    let server =
        FaultyHttpServer::start(vec![(object_route.clone(), FaultBehavior::ResetConnection)])
            .await
            .expect("fault server");
    let provider = S3PromotionFixture::provider().expect("S3 provider");
    let mut request = S3PromotionFixture::input(&server, 500, 8);
    request["body"] = json!("payload");

    // Act
    let first = provider
        .invoke(S3_TRANSFER_CAPABILITY, request.clone())
        .await
        .expect_err("first PUT attempt");
    let second = provider
        .invoke(S3_TRANSFER_CAPABILITY, request)
        .await
        .expect_err("retry PUT attempt");
    server.wait_for_requests(2).await;

    // Assert
    assert_eq!(first.code, CAPABILITY_PROVIDER_FAILED);
    assert!(first.retryable());
    assert_eq!(second.code, CAPABILITY_PROVIDER_FAILED);
    assert_eq!(server.requests().len(), 2);
    assert!(
        server
            .requests()
            .iter()
            .all(|request| request.method() == "PUT")
    );
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn mass_cancellation_closes_256_pending_s3_transfers() {
    // Arrange
    let object_route = S3PromotionFixture::route();
    let server = FaultyHttpServer::start(vec![(object_route.clone(), FaultBehavior::HangForever)])
        .await
        .expect("fault server");
    let provider = S3PromotionFixture::provider().expect("S3 provider");
    let request = S3PromotionFixture::input(&server, 30_000, 64);
    let harness = MassCancellationHarness::new(256, 0x38_512).expect("cancellation harness");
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
                        provider.invoke(S3_TRANSFER_CAPABILITY, request).await.map(|_| ())
                    } => result,
                }
            }
        })
        .await;

    // Assert
    assert_eq!(report.started, 256);
    assert_eq!(report.cancelled, 256);
    assert_eq!(report.observed_requests, 128);
    assert_eq!(report.failed, 0);
    assert!(report.is_clean());
    assert_eq!(active_requests.available_permits(), 128);
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn provider_diagnostics_do_not_expose_s3_secret_sentinels() {
    // Arrange
    let object_route = S3PromotionFixture::route();
    let server =
        FaultyHttpServer::start(vec![(object_route.clone(), FaultBehavior::ResetConnection)])
            .await
            .expect("fault server");
    let provider = S3PromotionFixture::provider().expect("S3 provider");
    let probe = RedactionProbe::new(["s3-access-key-sentinel", "s3-secret-key-sentinel"]);
    let request = S3PromotionFixture::input(&server, 500, 64);

    // Act
    let error = provider
        .invoke(S3_TRANSFER_CAPABILITY, request)
        .await
        .expect_err("closed S3 connection");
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
    assert_eq!(error.code, CAPABILITY_PROVIDER_FAILED);
    assert!(diagnostic.is_ok());
    assert!(display.is_ok());
    assert!(request_metadata.is_ok());
    assert!(logs.is_ok());
    server.shutdown().await.expect("shutdown");
}
