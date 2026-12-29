use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use futures::stream;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{pause, resume, timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use super::{
    ActivationWorker, ActivationWorkerEvent, CONTRACT_DIGEST, FlektorConnection, FlowControl,
    WorkerHello,
};
use crate::Scope;
use flektor_contracts::domain::context::{Principal, PrincipalKind};
use flektor_contracts::ports::{AcceptedTokens, VerifiedIdentity};
use flektor_host::protocol_impl::engine_service::flektor_engine_v1::engine_service_server::EngineServiceServer;
use flektor_host::protocol_impl::engine_service::{
    DirectWorkerAdmission, EngineAuthenticator, EngineCapabilities, EngineDispatcher,
    EngineGrpcService, RequestMetadata, WorkerActivationCommands, WorkerActivationEvent,
    WorkerActivationEvents, WorkerActivationStreamRequest,
};

struct RenewalHost {
    tokens: Arc<AcceptedTokens>,
    hellos: Mutex<Vec<WorkerHello>>,
    authenticated: Mutex<Vec<String>>,
}

#[async_trait]
impl EngineAuthenticator for RenewalHost {
    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        Some(self.tokens.clone())
    }

    async fn authenticate(&self, request: &RequestMetadata) -> Result<VerifiedIdentity, String> {
        let token = request
            .identity
            .token
            .as_deref()
            .ok_or("missing credential")?;
        if !self.tokens.accepts(token, Utc::now()) {
            return Err("unauthenticated".into());
        }
        self.authenticated
            .lock()
            .expect("recording")
            .push(token.to_owned());
        Ok(VerifiedIdentity {
            principal: Principal {
                subject: "worker".into(),
                kind: PrincipalKind::Service,
                on_behalf_of: None,
            },
            issuer: "test".into(),
            key_id: "test".into(),
            expires_at: Utc::now() + ChronoDuration::hours(1),
        })
    }
}

#[async_trait]
impl EngineDispatcher for RenewalHost {
    async fn invoke(&self, _: &str, _: &[u8]) -> Result<Vec<u8>, String> {
        Ok(Vec::new())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: vec![],
            operators: vec![],
            control_nodes: vec![],
            operations: vec![],
            ports: vec![],
            modules: vec![],
        }
    }

    async fn activation_stream_with_commands(
        &self,
        request: WorkerActivationStreamRequest,
        _: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        self.hellos
            .lock()
            .expect("hello recording")
            .push(request.hello);
        Ok(Box::pin(stream::once(async {
            Ok(WorkerActivationEvent::FlowControl(FlowControl {
                available_slots: 1,
            }))
        })))
    }
}

#[tokio::test]
async fn sdk_worker_stream_renews_with_the_new_token_inside_the_overlap_window() {
    // Arrange
    let host = Arc::new(RenewalHost {
        tokens: Arc::new(AcceptedTokens::new("old-sentinel").expect("tokens")),
        hellos: Mutex::new(Vec::new()),
        authenticated: Mutex::new(Vec::new()),
    });
    let service = EngineGrpcService::with_authenticator(host.clone(), host.clone())
        .with_worker_admission(Arc::new(DirectWorkerAdmission::new("default")))
        .with_contract_digest(CONTRACT_DIGEST)
        .expect("digest");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let connection = FlektorConnection::new(
        format!("http://{}", listener.local_addr().expect("address")),
        Scope::new("test-org", "workers", "test"),
    )
    .expect("connection");
    let (shutdown, stop) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(EngineServiceServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stop.await;
            }),
    );
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../contracts/1.0.0/fixtures/worker-protocol.json"
    ))
    .expect("fixture");
    let mut hello: WorkerHello =
        serde_json::from_value(fixture["frames"]["hello"].clone()).expect("hello");
    hello.contract_digest = CONTRACT_DIGEST.into();
    hello.reconnect_manifest.clear();
    hello.workflow_manifests =
        vec![json!({ "id": "orders", "version": "1.0.0", "manifestDigest": "sha256:orders-v1" })];
    let credential = Arc::new(Mutex::new("old-sentinel".to_owned()));
    let clock_paused = Arc::new(AtomicBool::new(false));
    let provider = {
        let credential = credential.clone();
        let clock_paused = clock_paused.clone();
        Arc::new(move || {
            if clock_paused.swap(false, Ordering::SeqCst) {
                resume();
            }
            credential.lock().expect("provider").clone()
        })
    };
    let mut worker = ActivationWorker::connect_with_token_provider(
        connection,
        provider,
        hello,
        Duration::from_secs(2),
    )
    .await
    .expect("worker");
    worker.receive().await.expect("initial frame");
    let now = Utc::now();
    let deadline = now + ChronoDuration::minutes(10);

    // Act
    *credential.lock().expect("provider") = "new-sentinel".into();
    host.tokens
        .replace(
            "old-sentinel",
            Some("new-sentinel".into()),
            Some(deadline),
            now,
        )
        .expect("rotation");
    pause();
    clock_paused.store(true, Ordering::SeqCst);
    let renewed = worker.receive().await.expect("renewed stream");
    let completed_before_deadline = Utc::now() < deadline;
    worker.close();
    let _ = shutdown.send(());
    timeout(Duration::from_secs(2), server)
        .await
        .expect("shutdown")
        .expect("task")
        .expect("server");

    // Assert
    assert!(matches!(
        renewed,
        Some(ActivationWorkerEvent::FlowControl(_))
    ));
    assert!(completed_before_deadline);
    assert_eq!(
        *host.authenticated.lock().expect("auth recording"),
        [
            "old-sentinel",
            "old-sentinel",
            "new-sentinel",
            "new-sentinel"
        ]
    );
    let hellos = host.hellos.lock().expect("hellos");
    assert_eq!(hellos.len(), 2);
    assert_ne!(hellos[0].session_id, hellos[1].session_id);
    assert_eq!(hellos[0].worker_instance_id, hellos[1].worker_instance_id);
}
