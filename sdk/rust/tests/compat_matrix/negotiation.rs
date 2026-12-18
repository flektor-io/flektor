//! Negotiation policy between mismatched contract versions.
//!
//! The engine negotiates strictly: a different contract digest, error catalog version, or product
//! minor version is rejected with `FAILED_PRECONDITION`; there is no degraded mode. These tests
//! pin that policy in both directions.

use std::sync::Arc;

use flektor_host::protocol_impl::flektor_engine_v1::engine_service_server::EngineService;
use flektor_host::protocol_impl::{CONTRACT_DIGEST, EngineGrpcService, flektor_engine_v1};
use flektor_sdk::{Flektor, FlektorError};
use tonic::{Code, Request, Status};

use crate::hosts::{CurrentHost, DivergentHost, StubDispatcher};

/// Negotiation request of a client, with each field overridable.
struct ClientHello {
    request: flektor_engine_v1::NegotiateRequest,
}

impl ClientHello {
    fn current() -> Self {
        Self {
            request: flektor_engine_v1::NegotiateRequest {
                client_min_version: 1,
                client_max_version: 1,
                capabilities: Vec::new(),
                handshake: true,
                contract_digest: CONTRACT_DIGEST.into(),
                product_version: "1.0.0".into(),
                error_contract_version: "1.0.0".into(),
            },
        }
    }

    fn with_contract_digest(mut self, digest: &str) -> Self {
        self.request.contract_digest = digest.into();
        self
    }

    fn with_error_contract_version(mut self, version: &str) -> Self {
        self.request.error_contract_version = version.into();
        self
    }

    fn with_product_version(mut self, version: &str) -> Self {
        self.request.product_version = version.into();
        self
    }

    async fn negotiate_with_current_engine(
        self,
    ) -> Result<flektor_engine_v1::NegotiateResponse, Status> {
        let service = EngineGrpcService::new(Arc::new(StubDispatcher))
            .with_contract_digest(CONTRACT_DIGEST)
            .expect("valid contract digest");
        service
            .negotiate(Request::new(self.request))
            .await
            .map(|response| response.into_inner())
    }
}

#[tokio::test]
async fn negotiate_rejects_client_with_different_contract_digest() {
    // Arrange
    let hello = ClientHello::current().with_contract_digest(DivergentHost::DIGEST);

    // Act
    let status = hello.negotiate_with_current_engine().await.unwrap_err();

    // Assert
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(status.message(), "contract digest mismatch");
}

#[tokio::test]
async fn negotiate_rejects_client_with_different_error_catalog_version() {
    // Arrange
    let hello = ClientHello::current().with_error_contract_version("2.0.0");

    // Act
    let status = hello.negotiate_with_current_engine().await.unwrap_err();

    // Assert
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(status.message(), "error catalog version is incompatible");
}

#[tokio::test]
async fn negotiate_rejects_client_with_incompatible_product_version() {
    // Arrange
    let hello = ClientHello::current().with_product_version("2.0.0");

    // Act
    let status = hello.negotiate_with_current_engine().await.unwrap_err();

    // Assert
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(
        status
            .message()
            .starts_with("product version is incompatible"),
        "unexpected message: {}",
        status.message()
    );
}

#[tokio::test]
async fn negotiate_accepts_client_with_matching_contract_versions() {
    // Arrange
    let hello = ClientHello::current();

    // Act
    let outcome = hello.negotiate_with_current_engine().await;

    // Assert
    assert!(
        outcome.is_ok(),
        "matching versions must negotiate: {outcome:?}"
    );
}

#[tokio::test]
async fn negotiate_rejects_an_unlisted_pre_release_contract_digest() {
    // Arrange
    let previous_digest = "sha256:b4bc72fb11240948bd419c2c69f42d530e3065e02cf6825d628f4e3d6430b397";
    let hello = ClientHello::current().with_contract_digest(previous_digest);

    // Act
    let response = hello.negotiate_with_current_engine().await;

    // Assert
    assert!(
        response.is_err(),
        "the first released bundle must not accept pre-release contract digests"
    );
}

#[tokio::test]
async fn host_with_different_digest_rejects_current_client() {
    // Arrange
    let divergent = DivergentHost::start().await;

    // Act
    let outcome = Flektor::connect(divergent.connection()).await;

    // Assert
    let error = outcome
        .err()
        .expect("a divergent Host must reject the client");
    assert!(
        matches!(&error, FlektorError::HttpStatus { status: 412, .. })
            || matches!(
                &error,
                FlektorError::Structured {
                    transport_status: Some(412),
                    ..
                }
            ),
        "expected a failed-precondition rejection, got {error:?}"
    );
    match &error {
        FlektorError::HttpStatus { body, .. } => assert_eq!(body, "<redacted>"),
        FlektorError::Structured { error, .. } => {
            assert_eq!(error.code_str(), "CONTRACT_INCOMPATIBLE")
        }
        _ => unreachable!("the status assertion above limits this to a negotiation rejection"),
    }
}

#[tokio::test]
async fn matching_digests_let_the_current_client_connect() {
    // Arrange
    let host = CurrentHost::start().await;

    // Act
    let worker = Flektor::connect(host.connection()).await;

    // Assert
    assert!(worker.is_ok(), "matching digests must negotiate");
    worker.unwrap().close().await.unwrap();
    host.stop().await;
}
