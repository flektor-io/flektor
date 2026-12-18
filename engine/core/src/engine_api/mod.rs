//! Transport-neutral boundary between the shared engine and workflow extensions.

pub use flektor_contracts::domain;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::fmt::Display as FmtDisplay;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;

// Neutral source-level boundary between the shared engine and workflow modules.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::contracts::durable_record::DurableExecution;
use crate::contracts::durable_signals::UpdateCompletion;
use crate::contracts::ports::WorkerActivationPort;
use crate::domain::context::{ExecutionRef, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::extension::AppendOnlyHistory;
use crate::domain::runtime::TraceContext;
use crate::domain::utils::{Component, JsonMap, Version};
use crate::domain::workflow::{DefinitionArtifact, WorkflowRegistration};
use crate::service::{Command, CommandMessage, NotificationMessage};
use thiserror::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
/// Reason a workflow owner key could not be constructed.
pub enum WorkflowOwnerKeyError {
    #[error("workflow owner key must be a trimmed lowercase identifier")]
    /// The value is empty, too long, untrimmed, or contains unsupported characters.
    InvalidIdentifier,
}

/// Transport-neutral VM command protocol shared by Core and workflow extensions.
///
/// The protocol is owned by this seam so optional workflow modules can use common command,
/// replay, and framing types without depending on the Core facade.
pub mod service;

/// Stable internal identity for the module that owns a workflow artifact.
///
/// Owner keys are registry metadata. Public workflow references never carry this value.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkflowOwnerKey(String);

impl WorkflowOwnerKey {
    /// Built-in owner key for Graph workflows executed by Core.
    pub const GRAPH: &'static str = "graph";

    /// Constructs an owner key from a bounded lowercase identifier.
    pub fn new(value: impl Into<String>) -> Result<Self, WorkflowOwnerKeyError> {
        let value = value.into();
        if value.is_empty()
            || value.len() > 128
            || value.trim() != value
            || !value.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-._".contains(&byte)
            })
        {
            return Err(WorkflowOwnerKeyError::InvalidIdentifier);
        }
        Ok(Self(value))
    }

    /// Returns the built-in Graph owner key.
    pub fn graph() -> Self {
        Self(Self::GRAPH.into())
    }

    /// Returns the stable identifier string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FmtDisplay for WorkflowOwnerKey {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}

/// Opaque canonical bytes and digest supplied by the artifact's owning module.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowArtifactRef {
    digest: String,
    canonical_bytes: Arc<[u8]>,
}

impl WorkflowArtifactRef {
    /// Copies the canonical digest and bytes from a registered workflow definition.
    pub fn from_definition(artifact: &DefinitionArtifact) -> Self {
        Self {
            digest: artifact.digest.to_string(),
            canonical_bytes: Arc::from(artifact.canonical_bytes.as_slice()),
        }
    }

    /// Returns the digest supplied by the artifact owner.
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// Returns the canonical serialized definition bytes supplied by the artifact owner.
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }
}

/// Common invocation data passed to an installed workflow executor.
/// The activation fence and replay history are validated before extension execution.
#[derive(Clone, Debug)]
#[allow(missing_docs)]
pub struct WorkflowExecutionContext {
    pub scope: ProductScope,
    pub workflow_id: String,
    pub version: Version,
    pub execution: ExecutionRef,
    pub idempotency_key: String,
    pub input: Value,
    /// Common activation identity and fence supplied by the Worker runtime.
    pub activation_id: String,
    pub session_id: String,
    pub lease_token: String,
    pub fence: u64,
    pub delivery_attempt: u32,
    /// Logical activation attempt used to derive deterministic command identities.
    pub invocation_attempt: u32,
    pub lease_expires_at: chrono::DateTime<chrono::Utc>,
    /// Logical workflow deadline, independent of the activation lease.
    pub deadline_at: Option<chrono::DateTime<chrono::Utc>>,
    pub trace_context: Option<TraceContext>,
    /// Commands and completions committed before this activation.
    pub replay_commands: AppendOnlyHistory<CommandMessage>,
    pub notifications: AppendOnlyHistory<NotificationMessage>,
    /// Opaque owner state restored from the previous activation.
    pub extension_state: Arc<Vec<u8>>,
    pub observed_cursor: u32,
    pub now: chrono::DateTime<chrono::Utc>,
    pub cancellation_requested: bool,
}

impl WorkflowExecutionContext {
    /// Checks identities, fencing values, replay ordering, and notification uniqueness.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        self.execution.validate()?;
        for (name, value) in [
            ("workflow_id", self.workflow_id.as_str()),
            ("idempotency_key", self.idempotency_key.as_str()),
            ("activation_id", self.activation_id.as_str()),
            ("session_id", self.session_id.as_str()),
            ("lease_token", self.lease_token.as_str()),
        ] {
            Component::validate_bounded(value, name, 256)?;
            if value.is_empty() || value.trim() != value {
                return Err(CoreError::InvalidCommand {
                    reason: format!("workflow execution {name} must be non-empty and trimmed"),
                });
            }
        }
        if self.fence == 0
            || self.delivery_attempt == 0
            || self.invocation_attempt == 0
            || self.lease_expires_at <= self.now
        {
            return Err(CoreError::InvalidCommand { reason: "workflow activation requires a positive fence and attempts and a future lease expiration".into(), });
        }
        if self.replay_commands.len() > service::DEFAULT_MAX_JOURNAL_ENTRIES
            || self.observed_cursor as usize > self.replay_commands.len()
        {
            return Err(CoreError::InvalidCommand {
                reason: "workflow execution replay history or cursor is invalid".into(),
            });
        }
        for (index, command) in self.replay_commands.iter().enumerate() {
            if command.index != index as u32 || command.fingerprint != command.command.fingerprint()
            {
                return Err(CoreError::InvalidCommand {
                    reason:
                        "workflow execution replay commands have an invalid index or fingerprint"
                            .into(),
                });
            }
        }
        let mut completion_ids = CollectionsBTreeSet::new();
        for notification in self.notifications.iter() {
            if notification.completion_id == 0 || !completion_ids.insert(notification.completion_id)
            {
                return Err(CoreError::InvalidCommand {
                    reason:
                        "workflow execution notifications require unique positive completion ids"
                            .into(),
                });
            }
        }
        Ok(())
    }
}

/// Outcome of one extension activation in the shared workflow runtime.
#[derive(Clone, Debug, PartialEq)]
#[allow(missing_docs)]
pub enum WorkflowExecutionOutcome {
    Running,
    Suspended { wait_key: Option<String> },
    Completed { output: Value },
    Failed { failure: WorkflowExecutionFailure },
}

/// Typed failure returned by an extension activation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub struct WorkflowExecutionFailure {
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub terminal: bool,
    pub pausable: bool,
    pub details: JsonMap,
}

/// Common command batch returned by one extension activation.
///
/// `extension_state` is stored and replayed by owner key. Core only inspects the
/// common VM commands and outcome, so it does not need the extension's wire types.
#[derive(Clone, Debug, PartialEq)]
#[allow(missing_docs)]
pub struct WorkflowCommandBatch {
    pub base_command_index: u32,
    pub commands: Vec<CommandMessage>,
    pub command_results: Vec<NotificationMessage>,
    pub extension_state: Vec<u8>,
    pub observed_cursor: u32,
    pub outcome: WorkflowExecutionOutcome,
}

impl WorkflowCommandBatch {
    /// Validates command ordering, durable results, cursor bounds, and the activation outcome.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.commands.len() > service::DEFAULT_MAX_JOURNAL_ENTRIES {
            return Err(CoreError::InvalidCommand {
                reason: "workflow command batch exceeds the journal limit".into(),
            });
        }
        for (offset, message) in self.commands.iter().enumerate() {
            let Some(expected) = self.base_command_index.checked_add(offset as u32) else {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow command batch index overflow".into(),
                });
            };
            if message.index != expected || message.fingerprint != message.command.fingerprint() {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow command batch has an invalid index or fingerprint".into(),
                });
            }
        }
        if self.observed_cursor > self.base_command_index {
            return Err(CoreError::InvalidCommand {
                reason: "workflow command batch observed cursor is ahead of its base index".into(),
            });
        }
        let expected_results = self
            .commands
            .iter()
            .filter_map(|message| match &message.command {
                Command::Run { completion_id, .. } => Some(*completion_id),
                _ => None,
            })
            .collect::<CollectionsBTreeSet<_>>();
        let mut result_ids = CollectionsBTreeSet::new();
        for result in &self.command_results {
            if result.completion_id == 0
                || !expected_results.contains(&result.completion_id)
                || !result_ids.insert(result.completion_id)
            {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow command result has no unique matching Run command".into(),
                });
            }
        }
        if result_ids != expected_results {
            return Err(CoreError::InvalidCommand {
                reason: "every new Run command must have a durable result".into(),
            });
        }
        if let Some(cancel_index) = self
            .commands
            .iter()
            .position(|message| matches!(&message.command, Command::Cancel { .. }))
            && cancel_index + 1 != self.commands.len()
        {
            return Err(CoreError::InvalidCommand {
                reason: "Cancel must be the final command in a workflow extension batch".into(),
            });
        }
        match &self.outcome {
            WorkflowExecutionOutcome::Suspended {
                wait_key: Some(wait_key),
            } => {
                Component::validate_bounded(wait_key, "workflow wait key", 256)?;
                if wait_key.trim().is_empty() || wait_key.trim() != wait_key {
                    return Err(CoreError::InvalidCommand {
                        reason: "workflow suspension wait key must be non-empty and trimmed".into(),
                    });
                }
            }
            WorkflowExecutionOutcome::Failed { failure }
                if failure.code.trim().is_empty()
                    || failure.code.trim() != failure.code
                    || failure.message.trim().is_empty()
                    || (failure.retryable && failure.terminal) =>
            {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow activation failure is invalid".into(),
                });
            }
            _ => {}
        }
        if let WorkflowExecutionOutcome::Failed { failure } = &self.outcome {
            Component::validate_bounded(&failure.code, "workflow failure code", 128)?;
            Component::validate_bounded(&failure.message, "workflow failure message", 64 * 1024)?;
        }
        Ok(())
    }
}

/// Validation hook for artifacts owned by a workflow module.
pub trait WorkflowRegistrer: Send + Sync {
    /// Returns the owner identity served by this registrar.
    fn owner_key(&self) -> &WorkflowOwnerKey;

    /// Validates that a registration is supported by the owning module.
    fn validate_registration(&self, registration: &WorkflowRegistration) -> Result<(), CoreError>;
}

/// Execution hook for an artifact owner mounted into the Host.
#[async_trait]
pub trait WorkflowExecutor: Send + Sync {
    /// Returns the owner identity served by this executor.
    fn owner_key(&self) -> &WorkflowOwnerKey;

    /// Reports whether the selected workflow declares the named signal.
    fn signal_declared(&self, _workflow_id: &str, _version: &str, _name: &str) -> bool {
        false
    }

    /// Reports whether the selected workflow declares the named query.
    fn query_declared(&self, _workflow_id: &str, _version: &str, _name: &str) -> bool {
        false
    }

    /// Reports whether the selected workflow declares the named update.
    fn update_declared(&self, _workflow_id: &str, _version: &str, _name: &str) -> bool {
        false
    }

    /// Evaluates a read-only query against a durable execution snapshot.
    fn query_message(
        &self,
        _snapshot: &DurableExecution,
        _name: &str,
        _payload: &Value,
    ) -> Result<Value, CoreError> {
        Err(CoreError::MessageHandlerUnavailable)
    }

    /// Validates an update request before it is committed to the execution journal.
    fn validate_message_update(
        &self,
        _snapshot: &DurableExecution,
        _name: &str,
        _payload: &Value,
    ) -> Result<(), CoreError> {
        Err(CoreError::MessageHandlerUnavailable)
    }

    /// Applies a validated update to the execution snapshot.
    fn execute_message_update(
        &self,
        _snapshot: &DurableExecution,
        _name: &str,
        _payload: &Value,
    ) -> Result<UpdateCompletion, CoreError> {
        Err(CoreError::MessageHandlerUnavailable)
    }

    /// Runs one owner activation and returns its commands and resulting outcome.
    async fn execute(
        &self,
        artifact: WorkflowArtifactRef,
        context: WorkflowExecutionContext,
        worker_activation: Option<&dyn WorkerActivationPort>,
    ) -> Result<WorkflowCommandBatch, CoreError>;
}

/// A Host-mounted registrar/executor pair for one workflow module.
/// Registration and execution hooks must report the same owner key.
pub struct WorkflowExtension {
    registrar: Arc<dyn WorkflowRegistrer>,
    executor: Arc<dyn WorkflowExecutor>,
}

impl WorkflowExtension {
    /// Creates a mounted extension after verifying that both hooks own the same module.
    pub fn new(
        registrar: Arc<dyn WorkflowRegistrer>,
        executor: Arc<dyn WorkflowExecutor>,
    ) -> Result<Self, CoreError> {
        if registrar.owner_key() != executor.owner_key() {
            return Err(CoreError::InvalidCommand {
                reason: "workflow extension registrar and executor owner keys differ".into(),
            });
        }
        Ok(Self {
            registrar,
            executor,
        })
    }

    /// Returns the owner key shared by the registrar and executor.
    pub fn owner_key(&self) -> &WorkflowOwnerKey {
        self.executor.owner_key()
    }

    /// Validates a registration against this extension's owner and registrar.
    pub fn validate_registration(
        &self,
        registration: &WorkflowRegistration,
    ) -> Result<(), CoreError> {
        if registration.program.owner_key() != self.owner_key().as_str() {
            return Err(CoreError::InvalidCommand {
                reason: "workflow registration owner does not match the mounted extension".into(),
            });
        }
        self.registrar.validate_registration(registration)
    }

    /// Validates and executes one activation through this extension.
    pub async fn execute(
        &self,
        artifact: WorkflowArtifactRef,
        context: WorkflowExecutionContext,
        worker_activation: Option<&dyn WorkerActivationPort>,
    ) -> Result<WorkflowCommandBatch, CoreError> {
        context.validate()?;
        let batch = self
            .executor
            .execute(artifact, context, worker_activation)
            .await?;
        batch.validate()?;
        Ok(batch)
    }

    /// Reports whether the workflow declares the named signal.
    pub fn signal_declared(&self, workflow_id: &str, version: &str, name: &str) -> bool {
        self.executor.signal_declared(workflow_id, version, name)
    }

    /// Reports whether the workflow declares the named query.
    pub fn query_declared(&self, workflow_id: &str, version: &str, name: &str) -> bool {
        self.executor.query_declared(workflow_id, version, name)
    }

    /// Reports whether the workflow declares the named update.
    pub fn update_declared(&self, workflow_id: &str, version: &str, name: &str) -> bool {
        self.executor.update_declared(workflow_id, version, name)
    }

    /// Evaluates a read-only query using the mounted executor.
    pub fn query_message(
        &self,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<Value, CoreError> {
        self.executor.query_message(snapshot, name, payload)
    }

    /// Validates a message update using the mounted executor.
    pub fn validate_message_update(
        &self,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<(), CoreError> {
        self.executor
            .validate_message_update(snapshot, name, payload)
    }

    /// Executes a validated message update using the mounted executor.
    pub fn execute_message_update(
        &self,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<UpdateCompletion, CoreError> {
        self.executor
            .execute_message_update(snapshot, name, payload)
    }
}

/// Host-owned lookup table for explicitly mounted workflow modules.
#[derive(Clone, Default)]
pub struct WorkflowExtensionRegistry {
    extensions: Arc<BTreeMap<WorkflowOwnerKey, Arc<WorkflowExtension>>>,
}

impl WorkflowExtensionRegistry {
    /// Mounts an extension under its owner key, rejecting duplicate owners.
    pub fn mount(&mut self, extension: WorkflowExtension) -> Result<(), CoreError> {
        let key = extension.owner_key().clone();
        if self.extensions.contains_key(&key) {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "workflow extension {key} is already mounted",
                    key = "<redacted>"
                ),
            });
        }
        Arc::make_mut(&mut self.extensions).insert(key, Arc::new(extension));
        Ok(())
    }

    /// Returns the extension mounted for the exact owner key.
    pub fn get(&self, owner_key: &WorkflowOwnerKey) -> Option<Arc<WorkflowExtension>> {
        self.extensions.get(owner_key).cloned()
    }

    /// Reports whether the mounted owner declares the named signal.
    pub fn signal_declared(
        &self,
        owner_key: &WorkflowOwnerKey,
        workflow_id: &str,
        version: &str,
        name: &str,
    ) -> bool {
        self.extensions
            .get(owner_key)
            .is_some_and(|extension| extension.signal_declared(workflow_id, version, name))
    }

    /// Reports whether the mounted owner declares the named query.
    pub fn query_declared(
        &self,
        owner_key: &WorkflowOwnerKey,
        workflow_id: &str,
        version: &str,
        name: &str,
    ) -> bool {
        self.extensions
            .get(owner_key)
            .is_some_and(|extension| extension.query_declared(workflow_id, version, name))
    }

    /// Reports whether the mounted owner declares the named update.
    pub fn update_declared(
        &self,
        owner_key: &WorkflowOwnerKey,
        workflow_id: &str,
        version: &str,
        name: &str,
    ) -> bool {
        self.extensions
            .get(owner_key)
            .is_some_and(|extension| extension.update_declared(workflow_id, version, name))
    }

    /// Evaluates a query through the extension selected by owner key.
    pub fn query_message(
        &self,
        owner_key: &WorkflowOwnerKey,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<Value, CoreError> {
        self.resolve(owner_key.as_str())?
            .query_message(snapshot, name, payload)
    }

    /// Validates an update through the extension selected by owner key.
    pub fn validate_message_update(
        &self,
        owner_key: &WorkflowOwnerKey,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<(), CoreError> {
        self.resolve(owner_key.as_str())?
            .validate_message_update(snapshot, name, payload)
    }

    /// Executes an update through the extension selected by owner key.
    pub fn execute_message_update(
        &self,
        owner_key: &WorkflowOwnerKey,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<UpdateCompletion, CoreError> {
        self.resolve(owner_key.as_str())?
            .execute_message_update(snapshot, name, payload)
    }

    /// Validates an extension-owned registration with the mounted owner.
    ///
    /// Graph registration remains owned by Core and is intentionally not routed through this
    /// registry. An unknown extension is reported explicitly; callers must not reinterpret its
    /// artifact as a Graph document or choose a different executor.
    pub fn validate_registration(
        &self,
        registration: &WorkflowRegistration,
    ) -> Result<(), CoreError> {
        let owner_key = registration.program.owner_key();
        if owner_key == WorkflowOwnerKey::GRAPH {
            return Err(CoreError::InvalidCommand {
                reason: "Graph registrations are validated by Core, not a workflow extension"
                    .into(),
            });
        }
        self.resolve(owner_key)?.validate_registration(registration)
    }

    /// Validates an extension-owned registration when that owner is mounted in this Host.
    ///
    /// Registrations for unmounted owners remain opaque registry data so a remote worker
    /// deployment can register them before its matching executor is installed. Resolution at
    /// execution time remains exact and returns `ExtensionUnavailable` when no owner is mounted.
    pub fn validate_if_mounted(
        &self,
        registration: &WorkflowRegistration,
    ) -> Result<(), CoreError> {
        let owner_key = registration.program.owner_key();
        if owner_key == WorkflowOwnerKey::GRAPH {
            return Ok(());
        }
        let key = WorkflowOwnerKey::new(owner_key).map_err(|error| CoreError::InvalidCommand {
            reason: error.to_string(),
        })?;
        if let Some(extension) = self.get(&key) {
            extension.validate_registration(registration)?;
        }
        Ok(())
    }

    /// Routes one selected artifact to exactly its mounted owner.
    pub async fn execute(
        &self,
        owner_key: &str,
        artifact: WorkflowArtifactRef,
        context: WorkflowExecutionContext,
        worker_activation: Option<&dyn WorkerActivationPort>,
    ) -> Result<WorkflowCommandBatch, CoreError> {
        self.resolve(owner_key)?
            .execute(artifact, context, worker_activation)
            .await
    }

    /// Executes the exact program selected by a shared catalog registration.
    ///
    /// The registration's owner and artifact are authoritative. Identity mismatches are rejected
    /// before dispatch, and an unavailable owner never falls back to another executor.
    pub async fn execute_registration(
        &self,
        registration: &WorkflowRegistration,
        context: WorkflowExecutionContext,
        worker_activation: Option<&dyn WorkerActivationPort>,
    ) -> Result<WorkflowCommandBatch, CoreError> {
        registration.validate()?;
        if context.scope != registration.scope
            || context.workflow_id != registration.definition_id
            || context.version != registration.version
        {
            return Err(CoreError::InvalidCommand {
                reason: "workflow activation does not match its selected registration".into(),
            });
        }
        let owner_key = registration.program.owner_key();
        if owner_key == WorkflowOwnerKey::GRAPH {
            return Err(CoreError::InvalidCommand {
                reason: "Graph programs are executed by Core, not a workflow extension".into(),
            });
        }
        self.resolve(owner_key)?
            .validate_registration(registration)?;
        self.execute(
            owner_key,
            WorkflowArtifactRef::from_definition(&registration.artifact),
            context,
            worker_activation,
        )
        .await
    }

    fn resolve(&self, owner_key: &str) -> Result<Arc<WorkflowExtension>, CoreError> {
        let key = WorkflowOwnerKey::new(owner_key).map_err(|error| CoreError::InvalidCommand {
            reason: error.to_string(),
        })?;
        self.get(&key)
            .ok_or_else(|| CoreError::ExtensionUnavailable {
                owner_key: key.to_string(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionProvenance, WorkflowProgram, WorkflowRegistration,
    };
    use serde_json::json;
    use std::sync::atomic::AtomicUsize as SyncAtomicAtomicUsize;
    use std::sync::atomic::Ordering as SyncAtomicOrdering;

    struct TestExtension {
        owner: WorkflowOwnerKey,
    }

    struct FailingTestExecutor {
        owner: WorkflowOwnerKey,
    }

    struct RecordingTestExtension {
        owner: WorkflowOwnerKey,
        executions: Arc<SyncAtomicAtomicUsize>,
    }

    impl WorkflowRegistrer for TestExtension {
        fn owner_key(&self) -> &WorkflowOwnerKey {
            &self.owner
        }

        fn validate_registration(
            &self,
            registration: &WorkflowRegistration,
        ) -> Result<(), CoreError> {
            if registration.program.owner_key() == self.owner.as_str() {
                Ok(())
            } else {
                Err(CoreError::InvalidCommand {
                    reason: "registration reached the wrong workflow owner".into(),
                })
            }
        }
    }

    #[async_trait]
    impl WorkflowExecutor for TestExtension {
        fn owner_key(&self) -> &WorkflowOwnerKey {
            &self.owner
        }

        async fn execute(
            &self,
            artifact: WorkflowArtifactRef,
            context: WorkflowExecutionContext,
            _worker_activation: Option<&dyn WorkerActivationPort>,
        ) -> Result<WorkflowCommandBatch, CoreError> {
            let batch = WorkflowCommandBatch {
                base_command_index: context.replay_commands.len() as u32,
                commands: Vec::new(),
                command_results: Vec::new(),
                extension_state: Vec::new(),
                observed_cursor: context.observed_cursor,
                outcome: WorkflowExecutionOutcome::Completed {
                    output: json!({
                        "owner": self.owner.as_str(),
                        "artifactDigest": artifact.digest(),
                        "input": context.input,
                    }),
                },
            };
            batch.validate()?;
            Ok(batch)
        }
    }

    impl WorkflowRegistrer for RecordingTestExtension {
        fn owner_key(&self) -> &WorkflowOwnerKey {
            &self.owner
        }

        fn validate_registration(
            &self,
            registration: &WorkflowRegistration,
        ) -> Result<(), CoreError> {
            if registration.program.owner_key() == self.owner.as_str() {
                Ok(())
            } else {
                Err(CoreError::InvalidCommand {
                    reason: "registration reached the wrong workflow owner".into(),
                })
            }
        }
    }

    #[async_trait]
    impl WorkflowExecutor for FailingTestExecutor {
        fn owner_key(&self) -> &WorkflowOwnerKey {
            &self.owner
        }

        async fn execute(
            &self,
            _artifact: WorkflowArtifactRef,
            _context: WorkflowExecutionContext,
            _worker_activation: Option<&dyn WorkerActivationPort>,
        ) -> Result<WorkflowCommandBatch, CoreError> {
            Err(CoreError::InvalidCommand {
                reason: "fixture executor failure".into(),
            })
        }
    }

    #[async_trait]
    impl WorkflowExecutor for RecordingTestExtension {
        fn owner_key(&self) -> &WorkflowOwnerKey {
            &self.owner
        }

        async fn execute(
            &self,
            _artifact: WorkflowArtifactRef,
            context: WorkflowExecutionContext,
            _worker_activation: Option<&dyn WorkerActivationPort>,
        ) -> Result<WorkflowCommandBatch, CoreError> {
            self.executions.fetch_add(1, SyncAtomicOrdering::SeqCst);
            Ok(WorkflowCommandBatch {
                base_command_index: context.replay_commands.len() as u32,
                commands: Vec::new(),
                command_results: Vec::new(),
                extension_state: Vec::new(),
                observed_cursor: context.observed_cursor,
                outcome: WorkflowExecutionOutcome::Completed {
                    output: Value::Null,
                },
            })
        }
    }

    fn extension(owner_key: &str) -> WorkflowExtension {
        let owner = WorkflowOwnerKey::new(owner_key).expect("owner key");
        WorkflowExtension::new(
            Arc::new(TestExtension {
                owner: owner.clone(),
            }),
            Arc::new(TestExtension { owner }),
        )
        .expect("matching registrar and executor")
    }

    fn registration(owner_key: &str) -> WorkflowRegistration {
        WorkflowRegistration {
            scope: ProductScope::default(),
            definition_id: "normalize".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::stage(
                br#"{"workflow":"normalize"}"#.to_vec(),
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Extension {
                owner_key: owner_key.into(),
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        }
    }

    fn execution_context() -> WorkflowExecutionContext {
        WorkflowExecutionContext {
            scope: ProductScope::default(),
            workflow_id: "normalize".into(),
            version: Version::init(),
            execution: ExecutionRef::new("execution-1", "run-0").expect("execution"),
            idempotency_key: "key-1".into(),
            input: json!({"value": 7}),
            activation_id: "activation-1".into(),
            session_id: "session-1".into(),
            lease_token: "lease-1".into(),
            fence: 1,
            delivery_attempt: 1,
            invocation_attempt: 1,
            lease_expires_at: chrono::DateTime::from_timestamp(1_767_262_110, 0)
                .expect("lease expiration"),
            deadline_at: None,
            trace_context: None,
            replay_commands: AppendOnlyHistory::default(),
            notifications: AppendOnlyHistory::default(),
            extension_state: Arc::new(Vec::new()),
            observed_cursor: 0,
            now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("time"),
            cancellation_requested: false,
        }
    }

    #[test]
    fn owner_and_artifact_helpers_keep_their_canonical_values() {
        let graph_owner = WorkflowOwnerKey::graph();
        assert_eq!(graph_owner.as_str(), WorkflowOwnerKey::GRAPH);
        assert!(WorkflowOwnerKey::new("invalid owner").is_err());

        let definition = registration("code").artifact;
        let artifact = WorkflowArtifactRef::from_definition(&definition);
        assert_eq!(artifact.digest(), definition.digest.to_string());
        assert_eq!(artifact.canonical_bytes(), definition.canonical_bytes);
    }

    #[test]
    fn extension_registration_is_routed_to_its_mounted_registrar() {
        let mut registry = WorkflowExtensionRegistry::default();
        registry.mount(extension("code")).expect("mount Code");

        registry
            .validate_registration(&registration("code"))
            .expect("validate registration");
    }

    #[test]
    fn opaque_registrations_for_unmounted_owners_remain_registerable() {
        let registry = WorkflowExtensionRegistry::default();

        registry
            .validate_if_mounted(&registration("code"))
            .expect("unmounted worker registration stays opaque");
    }

    #[test]
    fn mounted_owners_validate_their_own_registrations() {
        let mut registry = WorkflowExtensionRegistry::default();
        registry.mount(extension("code")).expect("mount Code");

        registry
            .validate_if_mounted(&registration("code"))
            .expect("mounted Code owner validates registration");
        assert!(
            registry
                .validate_if_mounted(&registration("another-owner"))
                .is_ok()
        );
    }

    #[test]
    fn an_unmounted_owner_fails_without_falling_back_to_another_executor() {
        let mut registry = WorkflowExtensionRegistry::default();
        registry.mount(extension("code")).expect("mount Code");

        let error = registry
            .validate_registration(&registration("other"))
            .expect_err("owner is not mounted");

        assert!(matches!(
            error,
            CoreError::ExtensionUnavailable { owner_key } if owner_key == "other"
        ));
    }

    #[test]
    fn activation_context_rejects_stale_leases_and_invalid_replay() {
        let mut context = execution_context();
        context.lease_expires_at = context.now;
        assert!(context.validate().is_err());

        let mut context = execution_context();
        context.observed_cursor = 1;
        assert!(context.validate().is_err());
    }

    #[test]
    fn command_batch_rejects_fingerprint_and_failure_flag_mismatches() {
        use crate::service::{Command, CommandMessage};

        let command = Command::Sleep {
            duration_ms: 10,
            completion_id: 1,
            name: None,
        };
        let mut batch = WorkflowCommandBatch {
            base_command_index: 0,
            commands: vec![CommandMessage {
                index: 0,
                fingerprint: command.fingerprint(),
                command,
            }],
            command_results: Vec::new(),
            extension_state: Vec::new(),
            observed_cursor: 0,
            outcome: WorkflowExecutionOutcome::Completed {
                output: Value::Null,
            },
        };
        assert!(batch.validate().is_ok());

        batch.commands[0].fingerprint.semantic_payload_sha256[0] ^= 1;
        assert!(batch.validate().is_err());

        batch.commands[0].fingerprint = batch.commands[0].command.fingerprint();
        batch.outcome = WorkflowExecutionOutcome::Failed {
            failure: WorkflowExecutionFailure {
                code: "WORKFLOW_FAILED".into(),
                message: "failed".into(),
                retryable: true,
                terminal: true,
                pausable: false,
                details: JsonMap::new(),
            },
        };
        assert!(batch.validate().is_err());
    }

    #[test]
    fn cancel_must_be_the_final_extension_command() {
        use crate::service::{Command, CommandMessage};

        let cancel = Command::Cancel {
            reason: "operator request".into(),
        };
        let mut batch = WorkflowCommandBatch {
            base_command_index: 0,
            commands: vec![CommandMessage {
                index: 0,
                fingerprint: cancel.fingerprint(),
                command: cancel,
            }],
            command_results: Vec::new(),
            extension_state: Vec::new(),
            observed_cursor: 0,
            outcome: WorkflowExecutionOutcome::Completed {
                output: Value::Null,
            },
        };
        assert!(batch.validate().is_ok());

        let end = Command::End;
        batch.commands.push(CommandMessage {
            index: 1,
            fingerprint: end.fingerprint(),
            command: end,
        });

        assert!(batch.validate().is_err());
    }

    #[tokio::test]
    async fn execution_is_dispatched_by_owner_and_receives_opaque_artifact() {
        let mut registry = WorkflowExtensionRegistry::default();
        registry.mount(extension("code")).expect("mount Code");
        let context = execution_context();

        let result = registry
            .execute_registration(&registration("code"), context, None)
            .await
            .expect("dispatch");

        let WorkflowExecutionOutcome::Completed { output } = result.outcome else {
            panic!("extension should complete")
        };
        assert_eq!(output["owner"], "code");
        assert_eq!(output["input"]["value"], 7);
        assert_eq!(
            output["artifactDigest"],
            registration("code").artifact.digest.to_string()
        );
    }

    #[tokio::test]
    async fn executor_failure_is_preserved_without_falling_back_to_another_owner() {
        // Arrange
        let code_owner = WorkflowOwnerKey::new("code").expect("Code owner");
        let fallback_owner = WorkflowOwnerKey::new("fallback").expect("fallback owner");
        let fallback_executions = Arc::new(SyncAtomicAtomicUsize::new(0));
        let code_extension = WorkflowExtension::new(
            Arc::new(TestExtension {
                owner: code_owner.clone(),
            }),
            Arc::new(FailingTestExecutor { owner: code_owner }),
        )
        .expect("failing Code extension");
        let fallback_extension = WorkflowExtension::new(
            Arc::new(RecordingTestExtension {
                owner: fallback_owner.clone(),
                executions: fallback_executions.clone(),
            }),
            Arc::new(RecordingTestExtension {
                owner: fallback_owner,
                executions: fallback_executions.clone(),
            }),
        )
        .expect("fallback extension");
        let mut registry = WorkflowExtensionRegistry::default();
        registry.mount(code_extension).expect("mount Code");
        registry
            .mount(fallback_extension)
            .expect("mount fallback owner");

        // Act
        let error = registry
            .execute_registration(&registration("code"), execution_context(), None)
            .await
            .expect_err("executor error should be returned");

        // Assert
        assert!(matches!(
            error,
            CoreError::InvalidCommand { reason: message } if message == "fixture executor failure"
        ));
        assert_eq!(fallback_executions.load(SyncAtomicOrdering::SeqCst), 0);
    }
}
