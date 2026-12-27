//! Code-worker session state, journal contract, and deterministic journal adapter.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::runtime::{PinnedProtocol, ProtocolError};
use flektor_core::engine_api::service::protocol::{
    AckMessage, Command, CommandFingerprint, CommandMessage, DurableFuture, EndMessage,
    InvocationTarget as ServiceInvocationTarget, NotificationMessage, ServiceFrame, ServiceLimits,
    ServiceProtocol, StartMessage, SuspendMessage, ValueOrFailure,
};
use flektor_runtime::adapters::service::cdc::CdcControlRequest;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

pub const CODE_JOURNAL_SCHEMA_VERSION: u16 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultPoint {
    BeforeCommandAppend,
    AfterCommandAppend,
    AfterEffect,
    AfterCompletionAppend,
    BeforeAck,
    BeforeSuspend,
    AfterWake,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FaultPlan {
    #[serde(default)]
    points: BTreeSet<FaultPoint>,
}

impl FaultPlan {
    pub fn with(mut self, point: FaultPoint) -> Self {
        self.points.insert(point);
        self
    }

    pub fn should_crash(&self, point: FaultPoint) -> bool {
        self.points.contains(&point)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProgramKind {
    #[default]
    Graph,
    Code,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodeJournalMetadata {
    pub schema_version: u16,
    pub protocol: PinnedProtocol,
    pub program_kind: ProgramKind,
    pub code_revision: String,
    #[serde(default)]
    pub deployment_id: Option<String>,
    pub now: DateTime<Utc>,
    pub random_seed: u64,
    pub length: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredCommand {
    pub index: u32,
    pub command: Command,
    pub fingerprint: CommandFingerprint,
}

impl StoredCommand {
    pub fn from_command(index: u32, command: Command) -> Self {
        let fingerprint = command.fingerprint();
        Self {
            index,
            command,
            fingerprint,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredNotification {
    pub sequence: u32,
    pub notification: NotificationMessage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionPhase {
    Negotiating,
    Replaying,
    Processing,
    Suspended,
    Closed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitAck {
    pub index: u32,
    pub journal_length: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum JournalError {
    #[error("code journal entry index conflict: expected {expected}, received {received}")]
    IndexConflict { expected: u32, received: u32 },
    #[error("code journal is full")]
    JournalFull,
    #[error("code journal invocation not found: <redacted>")]
    NotFound(String),
    #[error("code journal metadata conflict")]
    MetadataConflict,
    #[error("code journal storage is unavailable: <redacted>")]
    Storage(String),
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ServiceError {
    #[error("journal error: <redacted>")]
    Journal(#[from] JournalError),
    #[error(
        "journal mismatch at command {index} ({name}): expected {expected}, received {received}"
    )]
    JournalMismatch {
        index: u32,
        name: String,
        expected: String,
        received: String,
    },
    #[error("service protocol violation: <redacted>")]
    ProtocolViolation(String),
    #[error("unsupported service command <redacted>")]
    UnsupportedCommand(String),
    #[error("service endpoint unavailable: <redacted>")]
    EndpointUnavailable(String),
    #[error("pinned program/deployment is unavailable: <redacted>")]
    PinnedDeploymentUnavailable(String),
    #[error("service payload is too large")]
    PayloadTooLarge,
    #[error("service protocol error: <redacted>")]
    Protocol(#[from] ProtocolError),
    #[error("invalid session phase: <redacted>")]
    InvalidPhase(SessionPhase),
}

#[async_trait]
pub trait CodeJournalPort: Send + Sync {
    async fn metadata(&self, invocation_id: &str) -> Result<CodeJournalMetadata, JournalError>;
    async fn entries(&self, invocation_id: &str) -> Result<Vec<StoredCommand>, JournalError>;
    async fn notifications(
        &self,
        invocation_id: &str,
    ) -> Result<Vec<StoredNotification>, JournalError>;
    async fn append_command(
        &self,
        invocation_id: &str,
        expected_index: u32,
        command: StoredCommand,
    ) -> Result<CommitAck, JournalError>;
    async fn append_notification(
        &self,
        invocation_id: &str,
        notification: StoredNotification,
    ) -> Result<(), JournalError>;
}

#[derive(Clone, Debug, Default)]
struct TestJournal {
    metadata: Option<CodeJournalMetadata>,
    commands: Vec<StoredCommand>,
    notifications: Vec<StoredNotification>,
}

#[derive(Clone, Debug, Default)]
pub struct TestCodeJournal {
    journals: Arc<Mutex<BTreeMap<String, TestJournal>>>,
    limits: ServiceLimits,
}

impl TestCodeJournal {
    pub fn new(limits: ServiceLimits) -> Self {
        Self {
            journals: Arc::new(Mutex::new(BTreeMap::new())),
            limits,
        }
    }

    pub fn insert(&self, invocation_id: impl Into<String>, metadata: CodeJournalMetadata) {
        if let Ok(mut journals) = self.journals.lock() {
            journals.entry(invocation_id.into()).or_default().metadata = Some(metadata);
        }
    }

    fn with_journal<R>(
        &self,
        invocation_id: &str,
        operation: impl FnOnce(&mut TestJournal) -> Result<R, JournalError>,
    ) -> Result<R, JournalError> {
        let mut journals = self
            .journals
            .lock()
            .map_err(|_| JournalError::Storage("memory journal lock poisoned".into()))?;
        let journal = journals.entry(invocation_id.into()).or_default();
        operation(journal)
    }
}

#[async_trait]
impl CodeJournalPort for TestCodeJournal {
    async fn metadata(&self, invocation_id: &str) -> Result<CodeJournalMetadata, JournalError> {
        self.with_journal(invocation_id, |journal| {
            journal
                .metadata
                .clone()
                .ok_or_else(|| JournalError::NotFound(invocation_id.into()))
        })
    }

    async fn entries(&self, invocation_id: &str) -> Result<Vec<StoredCommand>, JournalError> {
        self.with_journal(invocation_id, |journal| Ok(journal.commands.clone()))
    }

    async fn notifications(
        &self,
        invocation_id: &str,
    ) -> Result<Vec<StoredNotification>, JournalError> {
        self.with_journal(invocation_id, |journal| Ok(journal.notifications.clone()))
    }

    async fn append_command(
        &self,
        invocation_id: &str,
        expected_index: u32,
        command: StoredCommand,
    ) -> Result<CommitAck, JournalError> {
        self.with_journal(invocation_id, |journal| {
            let actual = journal.commands.len() as u32;
            if actual != expected_index || command.index != expected_index {
                return Err(JournalError::IndexConflict {
                    expected: actual,
                    received: expected_index,
                });
            }
            if journal.commands.len() >= self.limits.max_journal_entries {
                return Err(JournalError::JournalFull);
            }
            journal.commands.push(command);
            if let Some(metadata) = journal.metadata.as_mut() {
                metadata.length = journal.commands.len() as u32;
            }
            Ok(CommitAck {
                index: expected_index,
                journal_length: journal.commands.len() as u32,
            })
        })
    }

    async fn append_notification(
        &self,
        invocation_id: &str,
        notification: StoredNotification,
    ) -> Result<(), JournalError> {
        self.with_journal(invocation_id, |journal| {
            let expected = journal.notifications.len() as u32;
            if notification.sequence != expected {
                return Err(JournalError::IndexConflict {
                    expected,
                    received: notification.sequence,
                });
            }
            journal.notifications.push(notification);
            Ok(())
        })
    }
}

#[derive(Clone)]
pub struct ServiceSession {
    invocation_id: String,
    journal: Arc<dyn CodeJournalPort>,
    metadata: CodeJournalMetadata,
    commands: Vec<StoredCommand>,
    notifications: Vec<StoredNotification>,
    cursor: usize,
    phase: SessionPhase,
    limits: ServiceLimits,
}

impl ServiceSession {
    pub async fn open(
        invocation_id: impl Into<String>,
        journal: Arc<dyn CodeJournalPort>,
        limits: ServiceLimits,
    ) -> Result<Self, ServiceError> {
        let invocation_id = invocation_id.into();
        let metadata = journal.metadata(&invocation_id).await?;
        let commands = journal.entries(&invocation_id).await?;
        let notifications = journal.notifications(&invocation_id).await?;
        let phase = if commands.is_empty() {
            SessionPhase::Processing
        } else {
            SessionPhase::Replaying
        };
        Ok(Self {
            invocation_id,
            journal,
            metadata,
            commands,
            notifications,
            cursor: 0,
            phase,
            limits,
        })
    }

    pub fn phase(&self) -> SessionPhase {
        self.phase
    }
    pub fn metadata(&self) -> &CodeJournalMetadata {
        &self.metadata
    }
    pub fn is_replaying(&self) -> bool {
        matches!(self.phase, SessionPhase::Replaying)
    }
    pub fn command_index(&self) -> u32 {
        self.cursor as u32
    }

    pub fn start_message(&self, target: ServiceInvocationTarget, key: String) -> StartMessage {
        StartMessage {
            invocation_id: self.invocation_id.clone(),
            debug_id: self.invocation_id.clone(),
            target,
            key,
            known_entries: self.commands.len() as u32,
            state: Vec::new(),
            partial_state: false,
            random_seed: self.metadata.random_seed,
            idempotency_key: String::new(),
            protocol: self.metadata.protocol.clone(),
            code_revision: self.metadata.code_revision.clone(),
            deployment_id: self.metadata.deployment_id.clone(),
            now: self.metadata.now,
        }
    }

    pub async fn command(&mut self, command: Command) -> Result<CommandMessage, ServiceError> {
        if matches!(self.phase, SessionPhase::Closed | SessionPhase::Failed) {
            return Err(ServiceError::InvalidPhase(self.phase));
        }
        let index = self.cursor as u32;
        let fingerprint = command.fingerprint();
        if let Some(expected) = self.commands.get(self.cursor) {
            if expected.fingerprint != fingerprint {
                self.phase = SessionPhase::Failed;
                return Err(ServiceError::JournalMismatch {
                    index,
                    name: command.name().into(),
                    expected: ServiceProtocol::redact_payload_fingerprint(&expected.fingerprint),
                    received: ServiceProtocol::redact_payload_fingerprint(&fingerprint),
                });
            }
            self.cursor += 1;
            if self.cursor == self.commands.len() {
                self.phase = SessionPhase::Processing;
            }
            return Ok(CommandMessage {
                index,
                command,
                fingerprint,
            });
        }
        let stored = StoredCommand::from_command(index, command.clone());
        self.journal
            .append_command(&self.invocation_id, index, stored.clone())
            .await?;
        self.commands.push(stored);
        self.cursor += 1;
        self.phase = SessionPhase::Processing;
        Ok(CommandMessage {
            index,
            command,
            fingerprint,
        })
    }

    pub async fn cdc_control(
        &mut self,
        target: ServiceInvocationTarget,
        request: CdcControlRequest,
        completion_id: u32,
    ) -> Result<CommandMessage, ServiceError> {
        request
            .validate()
            .map_err(|error| ServiceError::ProtocolViolation(error.to_string()))?;
        let payload = serde_json::to_vec(&request).map_err(|_error| {
            ServiceError::ProtocolViolation(format!(
                "encode CDC control: {error}",
                error = "<redacted>"
            ))
        })?;
        self.command(Command::Call {
            target,
            payload,
            content_type: "application/vnd.flektor.cdc-control+json".into(),
            completion_id,
        })
        .await
    }

    pub async fn commit_run_completion(
        &mut self,
        completion_id: u32,
        result: ValueOrFailure,
    ) -> Result<AckMessage, ServiceError> {
        let sequence = self.notifications.len() as u32;
        let notification = NotificationMessage {
            completion_id,
            result,
        };
        self.journal
            .append_notification(
                &self.invocation_id,
                StoredNotification {
                    sequence,
                    notification: notification.clone(),
                },
            )
            .await?;
        self.notifications.push(StoredNotification {
            sequence,
            notification: notification.clone(),
        });
        Ok(AckMessage {
            command_index: self.cursor.saturating_sub(1) as u32,
            committed: true,
            completion: Some(notification),
        })
    }

    pub fn notification(&self, completion_id: u32) -> Option<&ValueOrFailure> {
        self.notifications
            .iter()
            .find(|entry| entry.notification.completion_id == completion_id)
            .map(|entry| &entry.notification.result)
    }

    pub fn suspend(&mut self, future: DurableFuture) -> Result<ServiceFrame, ServiceError> {
        future
            .validate(0, &self.limits)
            .map_err(|error| ServiceError::ProtocolViolation(error.to_string()))?;
        if matches!(self.phase, SessionPhase::Closed | SessionPhase::Failed) {
            return Err(ServiceError::InvalidPhase(self.phase));
        }
        self.phase = SessionPhase::Suspended;
        Ok(ServiceFrame::Suspend(SuspendMessage { future }))
    }

    pub async fn wake(&mut self, notification: NotificationMessage) -> Result<(), ServiceError> {
        if !matches!(
            self.phase,
            SessionPhase::Suspended | SessionPhase::Replaying
        ) {
            return Err(ServiceError::InvalidPhase(self.phase));
        }
        let sequence = self.notifications.len() as u32;
        let stored = StoredNotification {
            sequence,
            notification,
        };
        self.journal
            .append_notification(&self.invocation_id, stored.clone())
            .await?;
        self.notifications.push(stored);
        self.phase = if self.cursor < self.commands.len() {
            SessionPhase::Replaying
        } else {
            SessionPhase::Processing
        };
        Ok(())
    }

    pub fn close(&mut self) -> Result<ServiceFrame, ServiceError> {
        if self.phase == SessionPhase::Failed {
            return Err(ServiceError::InvalidPhase(self.phase));
        }
        self.phase = SessionPhase::Closed;
        Ok(ServiceFrame::End(EndMessage {
            output: ValueOrFailure::Void,
        }))
    }
}
