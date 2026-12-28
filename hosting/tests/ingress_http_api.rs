use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{NodeContext, Principal, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::workflow::{SourceBinding, SourceBindingRef};
use flektor_contracts::ports::{
    IngestReceipt, IngressEnvelope, IngressError, RuntimeEventSource, SourceBindingRegistryPort,
};
use flektor_host::host::HostBuilder;
use flektor_host::ingress_http::{
    BearerProfile, GitHubEvent, GitHubIdentity, GitHubProfile, HttpIngressAdapter,
    HttpIngressConfig, HttpIngressRoute, IngressLimits, SecretWindow,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use tokio::net::TcpStream;

struct UnusedIngressPorts;

#[test]
fn github_ingress_exposes_payload_and_delivery_guid_identity_controls() {
    // Arrange
    let event = GitHubEvent::required(["/ref", "/repository"]);
    let now = Utc::now();
    let profile = GitHubProfile {
        secrets: BearerProfile {
            current: SecretWindow {
                secret_handle: "github-webhook-secret".into(),
                not_before: now - ChronoDuration::minutes(1),
                not_after: now + ChronoDuration::minutes(1),
            },
            next: None,
        },
        source: "urn:flektor:github:repo-owner/repo-name".into(),
        installation: None,
        events: BTreeMap::from([("push".into(), event.clone())]),
    };

    // Act
    let identity = event.identity;
    let guid_event = event.identity(GitHubIdentity::DeliveryGuid);

    // Assert
    assert_eq!(identity, GitHubIdentity::PayloadDigest);
    assert_eq!(guid_event.identity, GitHubIdentity::DeliveryGuid);
    assert_eq!(guid_event.required.len(), 2);
    assert_eq!(
        profile.events["push"].identity,
        GitHubIdentity::PayloadDigest
    );
}

#[async_trait]
impl RuntimeEventSource for UnusedIngressPorts {
    async fn ingest(
        &self,
        _context: &NodeContext,
        _binding: SourceBindingRef,
        _envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        Err(IngressError::Unavailable)
    }
}

#[async_trait]
impl SourceBindingRegistryPort for UnusedIngressPorts {
    async fn register(
        &self,
        _context: &NodeContext,
        binding: SourceBinding,
    ) -> Result<SourceBinding, CoreError> {
        Ok(binding)
    }

    async fn lookup(
        &self,
        _context: &NodeContext,
        _binding: &SourceBindingRef,
    ) -> Result<Option<SourceBinding>, CoreError> {
        Ok(None)
    }

    async fn active_bindings(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<SourceBinding>, CoreError> {
        Ok(Vec::new())
    }
}

impl SecretHandleResolver for UnusedIngressPorts {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::new(
            "secret.not_found",
            "secret is unavailable",
        ))
    }
}

#[tokio::test]
async fn registered_http_ingress_listener_closes_with_its_host_resource() {
    // Arrange
    let ports = Arc::new(UnusedIngressPorts);
    let adapter = HttpIngressAdapter::new(
        HttpIngressConfig::loopback(
            "127.0.0.1:0".parse().expect("loopback address"),
            vec![HttpIngressRoute {
                path: "/events".into(),
                scope: ProductScope::new("organization", "project", "test").expect("scope"),
                binding_id: "events".into(),
                principal: Principal::anonymous(),
                limits: IngressLimits::default(),
                allowed_remote_ips: Vec::new(),
                bearer: None,
            }],
        ),
        ports.clone(),
        ports.clone(),
        ports.as_ref(),
    )
    .expect("explicit ingress configuration");
    let running = Arc::new(adapter.bind().await.expect("explicitly bind listener"));
    let address = running.local_addr();
    let mut host = HostBuilder::in_memory()
        .resource(running.clone())
        .build()
        .expect("host with ingress resource");
    host.start().expect("start host");
    let connected = TcpStream::connect(address)
        .await
        .expect("listener accepts connections");
    drop(connected);

    // Act
    host.quiesce().expect("quiesce host");
    host.shutdown(Duration::from_secs(5))
        .await
        .expect("drain registered listener");
    let after_shutdown = TcpStream::connect(address).await;
    let repeated_shutdown = running.shutdown(Duration::from_secs(1)).await;

    // Assert
    assert!(after_shutdown.is_err());
    assert_eq!(repeated_shutdown, Ok(()));
}
