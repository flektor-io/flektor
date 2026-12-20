use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use flektor_contracts::tls::initialize_tls_provider;
use flektor_core::engine_api::service::codec::{FrameCodec, FrameDecoder};
use flektor_core::engine_api::service::protocol::{Failure, ServiceFrame, ServiceLimits};
use reqwest::Client;
use sha2::{Digest, Sha256};

mod session;
pub use session::*;

#[derive(Clone, Debug, Default)]
pub struct ServiceInvokerConfig {
    pub limits: ServiceLimits,
    pub endpoint: String,
}

#[async_trait]
pub trait ServiceTransport: Send + Sync {
    async fn exchange(&self, frames: Vec<u8>) -> Result<Vec<u8>, ServiceError>;
}

#[derive(Clone, Debug, Default)]
pub struct TestServiceTransport {
    sent: Arc<Mutex<Vec<Vec<u8>>>>,
    responses: Arc<Mutex<VecDeque<Vec<u8>>>>,
}

impl TestServiceTransport {
    pub fn push_response(&self, response: Vec<u8>) {
        if let Ok(mut responses) = self.responses.lock() {
            responses.push_back(response);
        }
    }
    pub fn sent(&self) -> Vec<Vec<u8>> {
        self.sent
            .lock()
            .map(|sent| sent.clone())
            .unwrap_or_default()
    }
}

#[async_trait]
impl ServiceTransport for TestServiceTransport {
    async fn exchange(&self, frames: Vec<u8>) -> Result<Vec<u8>, ServiceError> {
        self.sent
            .lock()
            .map_err(|_| ServiceError::EndpointUnavailable("memory transport lock".into()))?
            .push(frames);
        self.responses
            .lock()
            .map_err(|_| ServiceError::EndpointUnavailable("memory transport lock".into()))?
            .pop_front()
            .ok_or_else(|| ServiceError::EndpointUnavailable("no deterministic response".into()))
    }
}

#[derive(Clone, Debug)]
pub struct Http2ServiceTransport {
    client: Client,
    endpoint: String,
}

impl Http2ServiceTransport {
    pub fn new(endpoint: impl Into<String>) -> Result<Self, ServiceError> {
        initialize_tls_provider()
            .map_err(|error| ServiceError::EndpointUnavailable(error.to_string()))?;
        let client = Client::builder()
            .build()
            .map_err(|error| ServiceError::EndpointUnavailable(error.to_string()))?;
        Ok(Self {
            client,
            endpoint: endpoint.into(),
        })
    }
}

#[async_trait]
impl ServiceTransport for Http2ServiceTransport {
    async fn exchange(&self, frames: Vec<u8>) -> Result<Vec<u8>, ServiceError> {
        let response = self
            .client
            .post(&self.endpoint)
            .header("content-type", "application/vnd.flektor.service.v1")
            .body(frames)
            .send()
            .await
            .map_err(|error| ServiceError::EndpointUnavailable(error.to_string()))?;
        if !response.status().is_success() {
            return Err(ServiceError::EndpointUnavailable(
                response.status().to_string(),
            ));
        }
        response
            .bytes()
            .await
            .map(|bytes| bytes.to_vec())
            .map_err(|error| ServiceError::EndpointUnavailable(error.to_string()))
    }
}

#[derive(Clone)]
pub struct ServiceInvoker {
    config: ServiceInvokerConfig,
    journal: Arc<dyn CodeJournalPort>,
    transport: Arc<dyn ServiceTransport>,
}

impl ServiceInvoker {
    pub fn new(
        config: ServiceInvokerConfig,
        journal: Arc<dyn CodeJournalPort>,
        transport: Arc<dyn ServiceTransport>,
    ) -> Self {
        Self {
            config,
            journal,
            transport,
        }
    }

    pub async fn session(
        &self,
        invocation_id: impl Into<String>,
    ) -> Result<ServiceSession, ServiceError> {
        ServiceSession::open(
            invocation_id,
            Arc::clone(&self.journal),
            self.config.limits.clone(),
        )
        .await
    }

    pub async fn exchange(
        &self,
        frames: &[ServiceFrame],
    ) -> Result<Vec<ServiceFrame>, ServiceError> {
        let codec = FrameCodec::new(self.config.limits.clone());
        let mut encoded = Vec::new();
        for frame in frames {
            encoded.extend(
                codec
                    .encode(frame)
                    .map_err(|error| ServiceError::ProtocolViolation(error.to_string()))?,
            );
        }
        let bytes = self.transport.exchange(encoded).await?;
        let mut decoder = FrameDecoder::new(codec);
        decoder
            .push(&bytes)
            .map_err(|error| ServiceError::ProtocolViolation(error.to_string()))
    }
}

pub fn effect_id(invocation_id: &str, command_index: u32) -> String {
    let mut digest = Sha256::new();
    digest.update(invocation_id.as_bytes());
    digest.update([0]);
    digest.update(command_index.to_be_bytes());
    format!("effect:{}", hex_bytes(&digest.finalize()))
}

fn hex_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunExit {
    Success(Vec<u8>),
    TerminalFailure(Failure),
    RetryableFailure {
        failure: Failure,
        attempt_duration_ms: u64,
    },
}

#[cfg(test)]
mod tests {
    use crate::host_support::service_invoker::{
        Arc, CODE_JOURNAL_SCHEMA_VERSION, CodeJournalMetadata, CodeJournalPort, FaultPlan,
        FaultPoint, JournalError, ProgramKind, ServiceError, ServiceInvoker, ServiceInvokerConfig,
        ServiceSession, TestCodeJournal, TestServiceTransport, effect_id,
    };
    use flektor_contracts::domain::runtime::{PinnedProtocol, ProtocolVersion, VersionRange};
    use flektor_core::engine_api::service::codec::FrameCodec;
    use flektor_core::engine_api::service::protocol::{
        Command, DurableFuture, EndMessage, InvocationTarget as ServiceInvocationTarget,
        NegotiateMessage, NotificationMessage, ServiceFrame, ServiceLimits, ValueOrFailure,
    };

    fn metadata() -> CodeJournalMetadata {
        CodeJournalMetadata {
            schema_version: CODE_JOURNAL_SCHEMA_VERSION,
            protocol: PinnedProtocol::new(ProtocolVersion::V1, Default::default()),
            program_kind: ProgramKind::Code,
            code_revision: "rev-1".into(),
            deployment_id: Some("dep-1".into()),
            now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
            random_seed: 7,
            length: 0,
        }
    }

    async fn session() -> (TestCodeJournal, ServiceSession) {
        let journal = TestCodeJournal::new(ServiceLimits::default());
        journal.insert("inv", metadata());
        let session =
            ServiceSession::open("inv", Arc::new(journal.clone()), ServiceLimits::default())
                .await
                .unwrap();
        (journal, session)
    }

    #[tokio::test]
    async fn replay_is_strict_and_payloads_are_redacted() {
        // Arrange
        let journal = TestCodeJournal::new(ServiceLimits::default());
        journal.insert("inv", metadata());
        let mut first =
            ServiceSession::open("inv", Arc::new(journal.clone()), ServiceLimits::default())
                .await
                .unwrap();
        first
            .command(Command::Run {
                name: "one".into(),
                completion_id: 1,
                effect_id: effect_id("inv", 0),
            })
            .await
            .unwrap();
        drop(first);

        // Act
        let mut replay = ServiceSession::open("inv", Arc::new(journal), ServiceLimits::default())
            .await
            .unwrap();
        let error = replay
            .command(Command::Sleep {
                duration_ms: 1,
                completion_id: 1,
                name: None,
            })
            .await
            .unwrap_err();

        // Assert
        assert!(matches!(
            error,
            ServiceError::JournalMismatch { index: 0, .. }
        ));
        assert!(!error.to_string().contains("one"));
    }

    #[tokio::test]
    async fn run_completion_is_committed_before_ack() {
        // Arrange
        let (_journal, mut session) = session().await;
        session
            .command(Command::Run {
                name: "one".into(),
                completion_id: 1,
                effect_id: effect_id("inv", 0),
            })
            .await
            .unwrap();

        // Act
        let ack = session
            .commit_run_completion(1, ValueOrFailure::Void)
            .await
            .unwrap();

        // Assert
        assert!(ack.committed);
        assert_eq!(session.notification(1), Some(&ValueOrFailure::Void));
    }

    #[tokio::test]
    async fn memory_transport_is_deterministic() {
        // Arrange
        let transport = TestServiceTransport::default();
        let codec = FrameCodec::default();
        transport.push_response(
            codec
                .encode(&ServiceFrame::End(EndMessage {
                    output: ValueOrFailure::Void,
                }))
                .unwrap(),
        );
        let invoker = ServiceInvoker::new(
            ServiceInvokerConfig::default(),
            Arc::new(TestCodeJournal::default()),
            Arc::new(transport.clone()),
        );

        // Act
        let result = invoker
            .exchange(&[ServiceFrame::Negotiate(NegotiateMessage {
                client_range: VersionRange::v1(),
                capabilities: Default::default(),
                handshake: true,
            })])
            .await
            .unwrap();

        // Assert
        assert!(matches!(result[0], ServiceFrame::End(_)));
        assert_eq!(transport.sent().len(), 1);
    }

    #[tokio::test]
    async fn session_lifecycle_fault_plans_and_journal_boundaries_are_exercised() {
        // Arrange
        let (journal, mut session) = session().await;
        let target = ServiceInvocationTarget {
            namespace: "default".into(),
            environment: None,
            workflow: "demo".into(),
            version: "1.0.0".into(),
            version_tag: None,
            key: "key".into(),
            handler: "run".into(),
        };
        let plan = FaultPlan::default().with(FaultPoint::BeforeAck);

        // Act
        let start = session.start_message(target, "key".into());
        let suspended = session
            .suspend(DurableFuture::Completion { id: 1 })
            .expect("suspend");
        let wake = session
            .wake(NotificationMessage {
                completion_id: 1,
                result: ValueOrFailure::Void,
            })
            .await;
        let closed = session.close().expect("close");
        let missing = journal.metadata("missing").await;

        // Assert
        assert_eq!(start.random_seed, 7);
        assert!(matches!(suspended, ServiceFrame::Suspend(_)));
        assert!(wake.is_ok());
        assert!(matches!(closed, ServiceFrame::End(_)));
        assert!(matches!(missing, Err(JournalError::NotFound(_))));
        assert!(plan.should_crash(FaultPoint::BeforeAck));
        assert!(!plan.should_crash(FaultPoint::AfterWake));
        assert_eq!(effect_id("inv", 3), effect_id("inv", 3));
    }
}
