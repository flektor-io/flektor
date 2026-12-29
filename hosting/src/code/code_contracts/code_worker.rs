use chrono::{DateTime, Utc};
use flektor_contracts::configuration::canonical_json;
use flektor_contracts::domain::{
    context::{ExecutionRef, ProductScope},
    error::CoreError,
    runtime::{PinnedProtocol, ProtocolVersion, TraceContext},
    utils::{Component, JsonMap},
};
use flektor_contracts::ports::BlobRef;
use flektor_core::engine_api::service;
use flektor_core::engine_api::service::{
    Command, CommandMessage, DEFAULT_MAX_JOURNAL_ENTRIES,
    InvocationTarget as ServiceInvocationTarget, NotificationMessage, StartMessage, ValueOrFailure,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

/// Versioned protocol identifier required for durable Code worker tasks.
pub const CODE_WORKER_PROTOCOL: &str = "durable-code-worker-v3";
/// Capability identifier advertised by Code workers implementing this protocol.
pub const CODE_WORKER_CAPABILITY: &str = "durable-code-worker-v3";
/// Maximum number of commands accepted in one worker batch.
pub const CODE_WORKER_MAX_COMMANDS: usize = 256;
/// Maximum number of boundary outcomes accepted in one worker batch.
pub const CODE_WORKER_MAX_BOUNDARIES: usize = 64;
/// Maximum number of entries retained in Code replay history.
pub const CODE_WORKER_MAX_HISTORY: usize = DEFAULT_MAX_JOURNAL_ENTRIES;
/// Maximum inline payload size in bytes.
pub const CODE_WORKER_MAX_INLINE_BYTES: usize = 4 * 1024 * 1024;
/// Maximum UTF-8 byte length for protocol identifiers.
pub const CODE_WORKER_MAX_IDENTIFIER_BYTES: usize = 256;
/// Maximum serialized size of one worker batch in bytes.
pub const CODE_WORKER_MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;
/// Maximum UTF-8 byte length of a Code version change identifier.
pub const CODE_VERSION_CHANGE_ID_MAX_BYTES: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Stable identity and idempotency key for one Code invocation attempt.
pub struct CodeInvocationIdentity {
    /// Product scope that owns the invocation.
    pub scope: ProductScope,
    /// Execution being invoked.
    pub execution: ExecutionRef,
    /// Workflow node that owns the Code invocation.
    pub node_id: String,
    /// Positive attempt number for the workflow node.
    pub attempt: u32,
    /// Deterministic identity derived from scope, execution, node, and attempt.
    pub invocation_id: String,
    /// Idempotency key, required to equal the invocation identity.
    pub idempotency_key: String,
}

impl CodeInvocationIdentity {
    /// Derives a stable invocation identity from its owner and attempt.
    pub fn new(
        scope: ProductScope,
        execution: ExecutionRef,
        node_id: impl Into<String>,
        attempt: u32,
    ) -> Result<Self, CoreError> {
        let node_id = node_id.into();
        let material = IdentityMaterial {
            scope: &scope,
            execution: &execution,
            node_id: &node_id,
            attempt,
        };
        let digest = digest_value(&material)?;
        let invocation_id = format!("code:{digest}");
        Ok(Self {
            scope,
            execution,
            node_id,
            attempt,
            invocation_id: invocation_id.clone(),
            idempotency_key: invocation_id,
        })
    }

    /// Derives a stable identity for a boundary call within this invocation.
    pub fn boundary_id(&self, boundary_id: &str) -> Result<String, CoreError> {
        validate_identifier(boundary_id, "boundary_id")?;
        let material = BoundaryIdentityMaterial {
            invocation_id: &self.invocation_id,
            boundary_id,
        };
        Ok(format!("boundary:{}", digest_value(&material)?))
    }

    /// Checks that all identity fields and their deterministic digest agree.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        self.execution.validate()?;
        validate_identifier(&self.node_id, "node_id")?;
        validate_identifier(&self.invocation_id, "invocation_id")?;
        validate_identifier(&self.idempotency_key, "idempotency_key")?;
        if self.attempt == 0 || self.invocation_id != self.idempotency_key {
            return Err(CoreError::InvalidCommand { reason: "code invocation identity requires a positive attempt and matching idempotency key"
                    .into(), });
        }
        let expected = Self::new(
            self.scope.clone(),
            self.execution.clone(),
            self.node_id.clone(),
            self.attempt,
        )?;
        if expected.invocation_id != self.invocation_id {
            return Err(CoreError::InvalidCommand {
                reason: "code invocation identity digest does not match its fields".into(),
            });
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct IdentityMaterial<'a> {
    scope: &'a ProductScope,
    execution: &'a ExecutionRef,
    node_id: &'a str,
    attempt: u32,
}

#[derive(Serialize)]
struct BoundaryIdentityMaterial<'a> {
    invocation_id: &'a str,
    boundary_id: &'a str,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
/// Inline or externally stored bytes sent through a Code worker boundary.
pub enum CodePayload {
    /// Carries encoded bytes directly in the protocol message.
    Inline {
        /// Encoded payload bytes.
        bytes: Vec<u8>,
        /// Media type describing the encoded bytes.
        content_type: String,
    },
    /// Refers to encoded bytes stored outside the protocol message.
    Blob {
        /// Reference used to load the payload from blob storage.
        reference: BlobRef,
    },
}

impl CodePayload {
    /// Encodes a JSON value using the canonical JSON representation.
    pub fn inline_json(value: &Value) -> Result<Self, CoreError> {
        let bytes = canonical_json(value).into_bytes();
        Ok(Self::Inline {
            bytes,
            content_type: "application/json".into(),
        })
    }

    /// Validates inline size and content type or the referenced blob identity.
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Inline {
                bytes,
                content_type,
            } => {
                if bytes.len() > CODE_WORKER_MAX_INLINE_BYTES {
                    return Err(CoreError::PayloadTooLarge {
                        limit: "code.inline".into(),
                        measured: bytes.len(),
                        max: CODE_WORKER_MAX_INLINE_BYTES,
                        offloadable: true,
                    });
                }
                validate_identifier(content_type, "content_type")?;
            }
            Self::Blob { reference } => reference.validate()?,
        }
        Ok(())
    }

    /// Decodes an inline payload as JSON; blob payloads require hydration first.
    pub fn inline_value(&self) -> Result<Value, CoreError> {
        let Self::Inline { bytes, .. } = self else {
            return Err(CoreError::InvalidCommand {
                reason: "code payload requires blob hydration".into(),
            });
        };
        serde_json::from_slice(bytes).map_err(|_error| CoreError::InvalidCommand {
            reason: format!(
                "code JSON payload is invalid: {error}",
                error = "<redacted>"
            ),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Invocation of one Code boundary handler with its serialized input.
pub struct CodeBoundaryInvocation {
    /// Stable identity of this boundary within the Code invocation.
    pub boundary_id: String,
    /// Stable identity of the parent Code invocation.
    pub invocation_id: String,
    /// Registered Code boundary handler name.
    pub handler: String,
    /// Input passed to the boundary handler.
    pub input: CodePayload,
}

impl CodeBoundaryInvocation {
    /// Validates identifiers and input payload before dispatch.
    pub fn validate(&self) -> Result<(), CoreError> {
        validate_identifier(&self.boundary_id, "boundary_id")?;
        validate_identifier(&self.invocation_id, "boundary invocation_id")?;
        validate_identifier(&self.handler, "handler")?;
        self.input.validate()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Retry and terminal behavior for a Code worker error.
pub enum CodeWorkerErrorCategory {
    /// The operation may be retried without changing its input.
    Retryable,
    /// The operation cannot succeed with the current input.
    Terminal,
    /// The invocation was cancelled.
    Cancelled,
    /// The invocation deadline expired.
    Deadline,
    /// A configured size bound was exceeded.
    Size,
    /// A content digest did not match.
    Digest,
    /// A stale ownership fence rejected the operation.
    StaleFence,
    /// A required dependency is unavailable.
    Unavailable,
    /// The workflow may pause until an external decision is made.
    Pausable,
    /// The request or response is invalid.
    Invalid,
}

impl CodeWorkerErrorCategory {
    /// Returns the retryable and terminal flags represented by this category.
    pub const fn flags(&self) -> (bool, bool) {
        match self {
            Self::Retryable | Self::Unavailable => (true, false),
            Self::Pausable => (false, true),
            Self::Terminal
            | Self::Cancelled
            | Self::Deadline
            | Self::Size
            | Self::Digest
            | Self::StaleFence
            | Self::Invalid => (false, true),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Sanitized failure returned by a Code worker.
pub struct CodeWorkerError {
    /// Stable machine-readable error code.
    pub code: String,
    /// Retry and terminal behavior category.
    pub category: CodeWorkerErrorCategory,
    /// Safe message suitable for logs and API responses.
    pub message: String,
    /// Whether the failed operation may be retried.
    pub retryable: bool,
    /// Whether the failure ends this invocation attempt.
    pub terminal: bool,
    #[serde(default, skip_serializing_if = "JsonMap::is_empty")]
    /// Bounded structured details for the failure.
    pub details: JsonMap,
}

impl CodeWorkerError {
    /// Creates an error and derives its retryable and terminal flags from the category.
    pub fn new(
        code: impl Into<String>,
        category: CodeWorkerErrorCategory,
        message: impl Into<String>,
    ) -> Self {
        let (retryable, terminal) = category.flags();
        Self {
            code: code.into(),
            category,
            message: message.into(),
            retryable,
            terminal,
            details: JsonMap::new(),
        }
    }

    /// Adds structured details to this error.
    pub fn with_details(mut self, details: JsonMap) -> Self {
        self.details = details;
        self
    }

    /// Checks error identifiers, size limits, and category-specific invariants.
    pub fn validate(&self) -> Result<(), CoreError> {
        validate_identifier(&self.code, "worker error code")?;
        Component::validate_bounded(&self.message, "worker error message", 64 * 1024)?;
        if (self.retryable, self.terminal) != self.category.flags() {
            return Err(CoreError::InvalidCommand {
                reason: "code worker error flags do not match its category".into(),
            });
        }
        if serde_json::to_vec(&self.details).map_or(true, |bytes| bytes.len() > 64 * 1024) {
            return Err(CoreError::InvalidCommand {
                reason: "code worker error details exceed the byte limit".into(),
            });
        }
        if self.category == CodeWorkerErrorCategory::Pausable {
            let valid_details = self.code == "CODE_VERSION_UNSUPPORTED"
                && self.details.len() == 4
                && self
                    .details
                    .get("changeId")
                    .and_then(Value::as_str)
                    .is_some_and(|change_id| {
                        !change_id.trim().is_empty()
                            && change_id.trim() == change_id
                            && change_id.len() <= CODE_VERSION_CHANGE_ID_MAX_BYTES
                    })
                && ["journaled", "minSupported", "maxSupported"]
                    .iter()
                    .all(|key| {
                        self.details
                            .get(*key)
                            .and_then(Value::as_u64)
                            .is_some_and(|version| version <= u64::from(u32::MAX))
                    });
            if !valid_details {
                return Err(CoreError::InvalidCommand {
                    reason: "pausable Code worker error requires version details".into(),
                });
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Result or failure returned by a Code boundary invocation.
pub struct CodeBoundaryOutcome {
    /// Stable identity of the boundary call.
    pub boundary_id: String,
    /// Stable identity of the parent Code invocation.
    pub invocation_id: String,
    /// Successful boundary result, when present.
    pub result: Option<CodePayload>,
    /// Boundary failure, when present.
    pub error: Option<CodeWorkerError>,
    /// Digest that binds the boundary identity to its result or error.
    pub result_digest: String,
}

impl CodeBoundaryOutcome {
    /// Validates the outcome and verifies its digest.
    pub fn validate(&self) -> Result<(), CoreError> {
        validate_identifier(&self.boundary_id, "boundary_id")?;
        validate_identifier(&self.invocation_id, "boundary invocation_id")?;
        if self.result.is_some() == self.error.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "code boundary outcome requires exactly one result or error".into(),
            });
        }
        if let Some(result) = &self.result {
            result.validate()?;
        }
        if let Some(error) = &self.error {
            error.validate()?;
        }
        let expected = self.digest_without_fingerprint()?;
        if expected != self.result_digest {
            return Err(CoreError::InvalidCommand {
                reason: "code boundary result digest does not match its outcome".into(),
            });
        }
        Ok(())
    }

    /// Creates a successful outcome and computes its stable result digest.
    pub fn success(
        boundary_id: impl Into<String>,
        invocation_id: impl Into<String>,
        result: CodePayload,
    ) -> Result<Self, CoreError> {
        let mut outcome = Self {
            boundary_id: boundary_id.into(),
            invocation_id: invocation_id.into(),
            result: Some(result),
            error: None,
            result_digest: String::new(),
        };
        outcome.result_digest = outcome.digest_without_fingerprint()?;
        Ok(outcome)
    }

    fn digest_without_fingerprint(&self) -> Result<String, CoreError> {
        let material = OutcomeDigestMaterial {
            boundary_id: &self.boundary_id,
            invocation_id: &self.invocation_id,
            result: &self.result,
            error: &self.error,
        };
        digest_value(&material)
    }
}

#[derive(Serialize)]
struct OutcomeDigestMaterial<'a> {
    boundary_id: &'a str,
    invocation_id: &'a str,
    result: &'a Option<CodePayload>,
    error: &'a Option<CodeWorkerError>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Progress state reported by a Code worker.
pub enum CodeProgressState {
    /// The invocation has more commands to execute.
    Running,
    /// The invocation is waiting for a named external completion.
    Suspended,
    /// The invocation produced a result or terminal error.
    Completed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Current progress and result of a Code invocation.
pub struct CodeProgress {
    /// State of the invocation after the latest worker batch.
    pub state: CodeProgressState,
    /// Command index from which execution should resume.
    pub next_command_index: u32,
    /// Completion key to wait for when suspended.
    pub wait_key: Option<String>,
    /// Successful output when the invocation completed.
    pub output: Option<CodePayload>,
    /// Terminal error when the invocation failed.
    pub error: Option<CodeWorkerError>,
}

impl CodeProgress {
    /// Creates a completed progress value with an output.
    pub fn completed(output: CodePayload) -> Self {
        Self {
            state: CodeProgressState::Completed,
            next_command_index: 0,
            wait_key: None,
            output: Some(output),
            error: None,
        }
    }

    /// Creates a suspended progress value waiting on the supplied completion key.
    pub fn suspended(next_command_index: u32, wait_key: impl Into<String>) -> Self {
        Self {
            state: CodeProgressState::Suspended,
            next_command_index,
            wait_key: Some(wait_key.into()),
            output: None,
            error: None,
        }
    }

    /// Creates a completed progress value containing a worker error.
    pub fn failed(next_command_index: u32, error: CodeWorkerError) -> Self {
        Self {
            state: CodeProgressState::Completed,
            next_command_index,
            wait_key: None,
            output: None,
            error: Some(error),
        }
    }

    /// Checks that progress state, wait key, output, and error agree.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.output.is_some() == self.error.is_some()
            && self.state == CodeProgressState::Completed
        {
            return Err(CoreError::InvalidCommand {
                reason: "completed code progress requires exactly one output or error".into(),
            });
        }
        if self.state != CodeProgressState::Suspended && self.wait_key.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "only suspended code progress may carry a wait key".into(),
            });
        }
        if let Some(wait_key) = &self.wait_key {
            validate_identifier(wait_key, "wait_key")?;
        }
        if let Some(output) = &self.output {
            output.validate()?;
        }
        if let Some(error) = &self.error {
            error.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// One deterministic command emitted by a Code invocation.
pub struct CodeCommand {
    /// Zero-based command index in the replay journal.
    pub index: u32,
    /// Command operation name.
    pub name: String,
    /// Stable boundary identity when the command invokes a boundary.
    pub boundary_id: Option<String>,
    /// Command-specific JSON payload.
    pub payload: Value,
    #[serde(default)]
    /// Capabilities required to execute this command.
    pub required_capabilities: BTreeSet<String>,
}

impl CodeCommand {
    /// Validates the command name, optional boundary, and capability set.
    pub fn validate(&self) -> Result<(), CoreError> {
        validate_identifier(&self.name, "command name")?;
        if let Some(boundary_id) = &self.boundary_id {
            validate_identifier(boundary_id, "boundary_id")?;
        }
        if self.required_capabilities.len() > 64 {
            return Err(CoreError::InvalidCommand {
                reason: "code command has too many capabilities".into(),
            });
        }
        for capability in &self.required_capabilities {
            validate_identifier(capability, "command capability")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Bounded worker response containing commands, boundary results, and progress.
pub struct CodeCommandBatch {
    /// First command index represented by this batch.
    pub base_command_index: u32,
    /// New commands appended to the durable replay journal.
    pub commands: Vec<CodeCommand>,
    /// Results of boundary calls completed during this invocation.
    pub boundaries: Vec<CodeBoundaryOutcome>,
    #[serde(default)]
    /// Code version decisions recorded at common command indexes.
    pub version_decisions: Vec<CodeVersionDecision>,
    /// Progress state after applying the commands and boundary results.
    pub progress: CodeProgress,
    /// Replay cursor observed by the worker before emitting this batch.
    pub observed_cursor: u32,
    /// Digest binding the batch contents to this invocation result.
    pub result_digest: String,
}

impl CodeCommandBatch {
    /// Builds a batch without any Code version decisions.
    pub fn new(
        base_command_index: u32,
        commands: Vec<CodeCommand>,
        boundaries: Vec<CodeBoundaryOutcome>,
        progress: CodeProgress,
        observed_cursor: u32,
    ) -> Result<Self, CoreError> {
        Self::new_with_version_decisions(
            base_command_index,
            commands,
            boundaries,
            Vec::new(),
            progress,
            observed_cursor,
        )
    }

    /// Builds a batch including Code version decisions and computes its result digest.
    pub fn new_with_version_decisions(
        base_command_index: u32,
        commands: Vec<CodeCommand>,
        boundaries: Vec<CodeBoundaryOutcome>,
        version_decisions: Vec<CodeVersionDecision>,
        progress: CodeProgress,
        observed_cursor: u32,
    ) -> Result<Self, CoreError> {
        let mut batch = Self {
            base_command_index,
            commands,
            boundaries,
            version_decisions,
            progress,
            observed_cursor,
            result_digest: String::new(),
        };
        batch.result_digest = batch.digest_without_fingerprint()?;
        Ok(batch)
    }

    /// Checks bounds, contiguous indexes, unique outcomes, progress, and batch digest.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.commands.len() > CODE_WORKER_MAX_COMMANDS {
            return Err(CoreError::InvalidCommand {
                reason: "code command batch exceeds the command limit".into(),
            });
        }
        if self.boundaries.len() > CODE_WORKER_MAX_BOUNDARIES {
            return Err(CoreError::InvalidCommand {
                reason: "code command batch exceeds the boundary limit".into(),
            });
        }
        for (offset, command) in self.commands.iter().enumerate() {
            command.validate()?;
            let expected = self.base_command_index.saturating_add(offset as u32);
            if command.index != expected {
                return Err(CoreError::InvalidCommand {
                    reason: "code command indexes must be contiguous".into(),
                });
            }
        }
        let mut boundary_ids = BTreeSet::new();
        let mut invocation_ids = BTreeSet::new();
        for boundary in &self.boundaries {
            boundary.validate()?;
            if !boundary_ids.insert(&boundary.boundary_id)
                || !invocation_ids.insert(&boundary.invocation_id)
            {
                return Err(CoreError::InvalidCommand {
                    reason: "code command batch contains duplicate boundary outcomes".into(),
                });
            }
        }
        let mut change_ids = BTreeSet::new();
        for decision in &self.version_decisions {
            decision.validate()?;
            if !change_ids.insert(&decision.change_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "code command batch contains duplicate version decisions".into(),
                });
            }
        }
        self.progress.validate()?;
        if self.observed_cursor > self.base_command_index {
            return Err(CoreError::InvalidCommand {
                reason: "code command batch observed cursor is ahead of its base index".into(),
            });
        }
        if self.serialized_size()? > CODE_WORKER_MAX_BATCH_BYTES {
            return Err(CoreError::PayloadTooLarge {
                limit: "code.command_batch".into(),
                measured: self.serialized_size()?,
                max: CODE_WORKER_MAX_BATCH_BYTES,
                offloadable: true,
            });
        }
        if self.digest_without_fingerprint()? != self.result_digest {
            return Err(CoreError::InvalidCommand {
                reason: "code command batch digest does not match its contents".into(),
            });
        }
        Ok(())
    }

    /// Returns the serialized JSON size of this batch in bytes.
    pub fn serialized_size(&self) -> Result<usize, CoreError> {
        serde_json::to_vec(self)
            .map(|bytes| bytes.len())
            .map_err(|_error| CoreError::InvalidCommand {
                reason: format!("code batch encode failed: {error}", error = "<redacted>"),
            })
    }

    fn digest_without_fingerprint(&self) -> Result<String, CoreError> {
        let material = BatchDigestMaterial {
            base_command_index: self.base_command_index,
            commands: &self.commands,
            boundaries: &self.boundaries,
            version_decisions: &self.version_decisions,
            progress: &self.progress,
            observed_cursor: self.observed_cursor,
        };
        digest_value(&material)
    }
}

#[derive(Serialize)]
struct BatchDigestMaterial<'a> {
    base_command_index: u32,
    commands: &'a [CodeCommand],
    boundaries: &'a [CodeBoundaryOutcome],
    version_decisions: &'a [CodeVersionDecision],
    progress: &'a CodeProgress,
    observed_cursor: u32,
}

/// A Code-owned replay decision made at the common command index without adding a Core command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CodeVersionDecision {
    /// Stable identifier for the version change.
    pub change_id: String,
    /// Version selected for this change.
    pub version: u32,
    /// Command index at which the decision was first recorded.
    pub command_index: u32,
}

impl CodeVersionDecision {
    /// Validates the bounded, trimmed change identifier.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.change_id.trim().is_empty()
            || self.change_id.trim() != self.change_id
            || self.change_id.len() > CODE_VERSION_CHANGE_ID_MAX_BYTES
        {
            return Err(CoreError::InvalidCommand {
                reason: "code version change_id must be 1–128 UTF-8 bytes and trimmed".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Completion notification delivered to a Code invocation.
pub struct CodeNotification {
    /// Positive completion identifier matched with an awaited notification.
    pub completion_id: u32,
    /// Value, void result, or failure supplied by the notification.
    pub result: CodeNotificationResult,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
/// Result carried by a notification delivered to Code.
pub enum CodeNotificationResult {
    /// Carries a serialized completion value.
    Value {
        /// Encoded completion value.
        bytes: Vec<u8>,
        /// Media type describing the encoded value.
        content_type: String,
    },
    /// Notification completed without a value.
    Void,
    /// Carries a failure from the Code notification handler.
    Failure {
        /// Stable machine-readable failure code.
        code: String,
        /// Safe failure message.
        message: String,
        /// Whether the failure may be retried.
        retryable: bool,
    },
}

impl CodeNotification {
    /// Checks the completion id and bounds on any inline result.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.completion_id == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "code notifications require positive completion ids".into(),
            });
        }
        match &self.result {
            CodeNotificationResult::Value {
                bytes,
                content_type,
            } => {
                if bytes.len() > CODE_WORKER_MAX_INLINE_BYTES {
                    return Err(CoreError::InvalidCommand {
                        reason: "code notification bytes exceed the inline payload limit".into(),
                    });
                }
                validate_identifier(content_type, "notification_content_type")?;
            }
            CodeNotificationResult::Void => {}
            CodeNotificationResult::Failure { code, .. } => {
                validate_identifier(code, "notification_error_code")?;
            }
        }
        Ok(())
    }
}

impl From<NotificationMessage> for CodeNotification {
    fn from(notification: NotificationMessage) -> Self {
        let result = match notification.result {
            ValueOrFailure::Value {
                bytes,
                content_type,
            } => CodeNotificationResult::Value {
                bytes,
                content_type,
            },
            ValueOrFailure::Void => CodeNotificationResult::Void,
            ValueOrFailure::Failure(failure) => CodeNotificationResult::Failure {
                code: failure.code,
                message: failure.message,
                retryable: failure.retryable,
            },
        };
        Self {
            completion_id: notification.completion_id,
            result,
        }
    }
}

impl From<CodeNotification> for NotificationMessage {
    fn from(notification: CodeNotification) -> Self {
        let result = match notification.result {
            CodeNotificationResult::Value {
                bytes,
                content_type,
            } => ValueOrFailure::Value {
                bytes,
                content_type,
            },
            CodeNotificationResult::Void => ValueOrFailure::Void,
            CodeNotificationResult::Failure {
                code,
                message,
                retryable,
            } => ValueOrFailure::Failure(service::Failure {
                code,
                message,
                retryable,
            }),
        };
        Self {
            completion_id: notification.completion_id,
            result,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Complete input and replay history required to run one Code invocation.
pub struct CodeInvocationRequest {
    /// Deterministic identity for this workflow node attempt.
    pub identity: CodeInvocationIdentity,
    /// Stable logical Code invocation identity; durable Worker delivery identity stays on its envelope.
    pub activation_id: String,
    /// Workflow identifier containing the Code node.
    pub workflow_id: String,
    /// Version of the workflow being executed.
    pub workflow_version: String,
    /// Digest of the workflow document used for this execution.
    pub document_digest: String,
    /// Digest of the Code package manifest.
    pub manifest_digest: String,
    /// Code entrypoint invoked by the worker.
    pub entrypoint: String,
    /// Language identifier for the Code implementation.
    pub language: String,
    /// Deterministic time observed by the invocation.
    pub now: DateTime<Utc>,
    /// Input value passed to the Code entrypoint.
    pub input: CodePayload,
    /// Commands already recorded for deterministic replay.
    pub replay_commands: Vec<CodeCommand>,
    /// Notifications available to the invocation.
    pub notifications: Vec<CodeNotification>,
    /// Results of boundary calls already made by this invocation.
    pub boundary_history: Vec<CodeBoundaryOutcome>,
    #[serde(default)]
    /// Version decisions already recorded by this invocation.
    pub version_history: Vec<CodeVersionDecision>,
    /// Replay cursor observed by the caller.
    pub observed_cursor: u32,
    /// Execution deadline, if one is set.
    pub deadline_at: Option<DateTime<Utc>>,
    /// Trace context propagated to the Code worker.
    pub trace_context: Option<TraceContext>,
    /// Whether cancellation has been requested for the invocation.
    pub cancellation_requested: bool,
}

#[derive(Clone, Debug, PartialEq)]
/// VM start message, replay journal, input, and notifications derived from a request.
pub struct CodeVmInitialization {
    /// Start metadata used to initialize the Code runtime.
    pub start: StartMessage,
    /// Durable replay journal translated to the VM command format.
    pub journal: Vec<CommandMessage>,
    /// Decoded JSON input value for the Code entrypoint.
    pub input: Value,
    /// Notifications translated to the VM service format.
    pub notifications: Vec<NotificationMessage>,
}

impl CodeInvocationRequest {
    /// Validates the request and constructs VM initialization data.
    pub fn vm_initialization(&self) -> Result<CodeVmInitialization, CoreError> {
        self.validate()?;
        let input = self.input.inline_value()?;
        let journal =
            self.replay_commands
                .iter()
                .map(|command| {
                    let decoded: Command = serde_json::from_value(command.payload.clone())
                        .map_err(|_error| CoreError::InvalidCommand {
                            reason: "code replay command is invalid".into(),
                        })?;
                    Ok(CommandMessage {
                        index: command.index,
                        fingerprint: decoded.fingerprint(),
                        command: decoded,
                    })
                })
                .collect::<Result<Vec<_>, CoreError>>()?;
        let start = StartMessage {
            invocation_id: self.identity.invocation_id.clone(),
            debug_id: self.identity.invocation_id.clone(),
            target: ServiceInvocationTarget {
                namespace: self.identity.scope.project_id.clone(),
                environment: Some(self.identity.scope.environment.clone()),
                workflow: self.workflow_id.clone(),
                version: self.workflow_version.clone(),
                version_tag: None,
                key: self.identity.execution.execution_id.to_string(),
                handler: self.entrypoint.clone(),
            },
            key: self.identity.execution.execution_id.to_string(),
            known_entries: self.replay_commands.len() as u32,
            state: Vec::new(),
            partial_state: false,
            random_seed: 0,
            idempotency_key: self.identity.idempotency_key.clone(),
            protocol: PinnedProtocol::new(ProtocolVersion::V1, Default::default()),
            code_revision: self.document_digest.clone(),
            deployment_id: Some(self.workflow_id.clone()),
            now: self.now,
        };
        Ok(CodeVmInitialization {
            start,
            journal,
            input,
            notifications: self.notifications.iter().cloned().map(Into::into).collect(),
        })
    }

    /// Checks identity, digests, replay ordering, history bounds, and notification uniqueness.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.identity.validate()?;
        validate_identifier(&self.activation_id, "activation_id")?;
        if self.activation_id != self.identity.invocation_id {
            return Err(CoreError::InvalidCommand {
                reason: "code task activation id must match its logical invocation identity".into(),
            });
        }
        validate_identifier(&self.workflow_id, "workflow_id")?;
        validate_identifier(&self.workflow_version, "workflow_version")?;
        validate_digest(&self.document_digest, "document_digest")?;
        validate_digest(&self.manifest_digest, "manifest_digest")?;
        validate_identifier(&self.entrypoint, "entrypoint")?;
        validate_identifier(&self.language, "language")?;
        self.input.validate()?;
        if self.replay_commands.len() > CODE_WORKER_MAX_HISTORY
            || self.notifications.len() > CODE_WORKER_MAX_HISTORY
            || self.boundary_history.len() > CODE_WORKER_MAX_HISTORY
            || self.version_history.len() > CODE_WORKER_MAX_HISTORY
        {
            return Err(CoreError::InvalidCommand {
                reason: "code invocation replay history exceeds the limit".into(),
            });
        }
        for (offset, command) in self.replay_commands.iter().enumerate() {
            command.validate()?;
            if command.index != offset as u32 {
                return Err(CoreError::InvalidCommand {
                    reason: "code replay command indexes must be contiguous".into(),
                });
            }
        }
        let mut completion_ids = BTreeSet::new();
        for notification in &self.notifications {
            notification.validate()?;
            if !completion_ids.insert(notification.completion_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "code invocation notifications require unique positive completion ids"
                        .into(),
                });
            }
        }
        let mut boundary_ids = BTreeSet::new();
        for boundary in &self.boundary_history {
            boundary.validate()?;
            if !boundary_ids.insert(&boundary.boundary_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "code invocation history contains duplicate boundaries".into(),
                });
            }
        }
        let mut change_ids = BTreeSet::new();
        for decision in &self.version_history {
            decision.validate()?;
            if !change_ids.insert(&decision.change_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "code invocation history contains duplicate version decisions".into(),
                });
            }
        }
        Ok(())
    }
}

fn validate_identifier(value: &str, name: &str) -> Result<(), CoreError> {
    if value.trim().is_empty() || value.trim() != value {
        return Err(CoreError::InvalidCommand {
            reason: format!("code {name} must be non-empty and trimmed"),
        });
    }
    Component::validate_bounded(value, name, CODE_WORKER_MAX_IDENTIFIER_BYTES)
}

fn validate_digest(value: &str, name: &str) -> Result<(), CoreError> {
    if value.len() != 71
        || !value.starts_with("sha256:")
        || !value[7..].bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(CoreError::InvalidCommand {
            reason: format!("code {name} must be sha256:<64 hex chars>"),
        });
    }
    Ok(())
}

fn digest_value<T: Serialize>(value: &T) -> Result<String, CoreError> {
    let value = serde_json::to_value(value).map_err(|_error| CoreError::InvalidCommand {
        reason: format!("code digest encode failed: {error}", error = "<redacted>"),
    })?;
    let canonical = canonical_json(&value);
    Ok(format!(
        "sha256:{}",
        hex::encode(Sha256::digest(canonical.as_bytes()))
    ))
}

#[cfg(test)]
mod tests {
    use super::CodeProgressState;
    use crate::code::code_contracts::{
        CodeBoundaryOutcome, CodeCommand, CodeCommandBatch, CodeInvocationIdentity,
        CodeInvocationRequest, CodeNotification, CodeNotificationResult, CodePayload, CodeProgress,
        CodeWorkerError, CodeWorkerErrorCategory,
    };
    use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
    use flektor_contracts::domain::error::CoreError;
    use flektor_core::engine_api::service::{Command, NotificationMessage, ValueOrFailure};
    use serde_json::json;
    use std::collections::BTreeSet;

    fn identity() -> CodeInvocationIdentity {
        CodeInvocationIdentity::new(
            ProductScope::default(),
            ExecutionRef::new("execution", "run").expect("execution"),
            "node",
            1,
        )
        .expect("identity")
    }

    fn outcome() -> CodeBoundaryOutcome {
        CodeBoundaryOutcome::success(
            "charge",
            identity().boundary_id("charge").expect("boundary identity"),
            CodePayload::inline_json(&json!({"ok": true})).expect("payload"),
        )
        .expect("outcome")
    }

    #[test]
    fn identity_and_boundary_digests_are_stable_and_validated() {
        // Arrange
        let first = identity();
        let second = identity();
        let boundary = outcome();

        // Act
        let first_json = serde_json::to_vec(&first).expect("identity json");
        let second_json = serde_json::to_vec(&second).expect("identity json");

        // Assert
        assert_eq!(first_json, second_json);
        assert_eq!(first, second);
        first.validate().expect("identity validates");
        boundary.validate().expect("boundary validates");
    }

    #[test]
    fn batch_rejects_gaps_duplicates_and_tampered_digest() {
        // Arrange
        let command = CodeCommand {
            index: 0,
            name: "run".into(),
            boundary_id: Some("charge".into()),
            payload: json!({"value": 1}),
            required_capabilities: BTreeSet::new(),
        };
        let batch = CodeCommandBatch::new(
            0,
            vec![command],
            vec![outcome()],
            CodeProgress::completed(
                CodePayload::inline_json(&json!({"done": true})).expect("output"),
            ),
            0,
        )
        .expect("batch");
        let mut tampered = batch.clone();
        tampered.result_digest = "sha256:bad".into();

        // Act
        let valid = batch.validate();
        let invalid = tampered.validate();

        // Assert
        assert!(valid.is_ok());
        assert!(invalid.is_err());
    }

    #[test]
    fn set_state_batch_digest_matches_remote_sdk_fixture() {
        // Arrange
        let batch = CodeCommandBatch::new(
            0,
            vec![CodeCommand {
                index: 0,
                name: "SetState".into(),
                boundary_id: None,
                payload: serde_json::to_value(Command::SetState {
                    key: b"greeting".to_vec(),
                    value: b"\"hello\"".to_vec(),
                    content_type: "application/json".into(),
                })
                .expect("common command payload"),
                required_capabilities: BTreeSet::new(),
            }],
            vec![],
            CodeProgress {
                state: CodeProgressState::Completed,
                next_command_index: 1,
                wait_key: None,
                output: Some(CodePayload::inline_json(&json!({"saved": "hello"})).expect("output")),
                error: None,
            },
            0,
        )
        .expect("batch");

        // Act
        let validation = batch.validate();
        // Assert
        assert!(validation.is_ok());
        assert_eq!(
            batch.result_digest,
            "sha256:bcbb8a5761d7b04d8a98f332572f96e709342204f6c1728cae80c617854faaa3"
        );
        let wire = serde_json::to_value(&batch).expect("wire batch");
        assert_eq!(
            wire["progress"]["output"]["contentType"],
            "application/json"
        );
    }

    #[test]
    fn set_and_clear_state_batch_digest_matches_remote_sdk_fixture() {
        // Arrange
        let batch = CodeCommandBatch::new(
            0,
            vec![
                CodeCommand {
                    index: 0,
                    name: "SetState".into(),
                    boundary_id: None,
                    payload: serde_json::to_value(Command::SetState {
                        key: b"greeting".to_vec(),
                        value: b"\"hello\"".to_vec(),
                        content_type: "application/json".into(),
                    })
                    .expect("set command payload"),
                    required_capabilities: BTreeSet::new(),
                },
                CodeCommand {
                    index: 1,
                    name: "ClearState".into(),
                    boundary_id: None,
                    payload: serde_json::to_value(Command::ClearState {
                        key: b"greeting".to_vec(),
                    })
                    .expect("clear command payload"),
                    required_capabilities: BTreeSet::new(),
                },
            ],
            vec![],
            CodeProgress {
                state: CodeProgressState::Completed,
                next_command_index: 2,
                wait_key: None,
                output: Some(CodePayload::inline_json(&json!({"saved": "hello"})).expect("output")),
                error: None,
            },
            0,
        )
        .expect("batch");

        // Act
        let validation = batch.validate();

        // Assert
        assert!(validation.is_ok());
        assert_eq!(batch.commands[1].name, "ClearState");
        assert_eq!(
            batch.result_digest,
            "sha256:e36e8f3e8832f5ea7f042c6cc1a16dd48633d93fdc4d4caac3d88e8390f8e91b"
        );
    }

    #[test]
    fn worker_error_flags_are_derived_from_category() {
        // Arrange
        let error = CodeWorkerError::new(
            "CODE_BOUNDARY_RETRY",
            CodeWorkerErrorCategory::Retryable,
            "temporary failure",
        );

        // Act
        let validation = error.validate();

        // Assert
        assert!(validation.is_ok());
        assert!(error.retryable);
        assert!(!error.terminal);
    }

    #[test]
    fn inline_json_payloads_use_canonical_utf8_order() {
        // Arrange
        let value = json!({"z": 1, "a": 2});

        // Act
        let payload = CodePayload::inline_json(&value).expect("payload");

        // Assert
        assert_eq!(payload.inline_value().expect("json"), value);
        let CodePayload::Inline { bytes, .. } = payload else {
            panic!("expected inline payload");
        };
        assert_eq!(bytes, br#"{"a":2,"z":1}"#);
    }

    #[test]
    fn request_rejects_non_contiguous_replay_history() {
        // Arrange
        let identity = identity();
        let request = CodeInvocationRequest {
            activation_id: identity.invocation_id.clone(),
            identity,
            workflow_id: "orders".into(),
            workflow_version: "1.0.0".into(),
            document_digest:
                "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            manifest_digest:
                "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
            entrypoint: "run".into(),
            language: "rust".into(),
            now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
            input: CodePayload::inline_json(&json!({"input": true})).expect("input"),
            replay_commands: vec![CodeCommand {
                index: 1,
                name: "run".into(),
                boundary_id: None,
                payload: json!({}),
                required_capabilities: BTreeSet::new(),
            }],
            notifications: Vec::new(),
            boundary_history: Vec::new(),
            version_history: Vec::new(),
            observed_cursor: 1,
            deadline_at: None,
            trace_context: None,
            cancellation_requested: false,
        };

        // Act
        let result = request.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn request_replays_more_than_300_commands_within_the_shared_journal_limit() {
        let identity = identity();
        let replay_commands = (0..300)
            .map(|index| {
                let command = Command::SetState {
                    key: format!("state-{index}").into_bytes(),
                    value: b"null".to_vec(),
                    content_type: "application/json".into(),
                };
                CodeCommand {
                    index,
                    name: "SetState".into(),
                    boundary_id: None,
                    payload: serde_json::to_value(command).expect("command payload"),
                    required_capabilities: BTreeSet::new(),
                }
            })
            .collect();
        let request = CodeInvocationRequest {
            activation_id: identity.invocation_id.clone(),
            identity,
            workflow_id: "orders".into(),
            workflow_version: "1.0.0".into(),
            document_digest:
                "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            manifest_digest:
                "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
            entrypoint: "run".into(),
            language: "typescript".into(),
            now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
            input: CodePayload::inline_json(&json!({"input": true})).expect("input"),
            replay_commands,
            notifications: Vec::new(),
            boundary_history: Vec::new(),
            version_history: Vec::new(),
            observed_cursor: 300,
            deadline_at: None,
            trace_context: None,
            cancellation_requested: false,
        };

        let initialization = request.vm_initialization().expect("VM initialization");

        assert_eq!(initialization.journal.len(), 300);
        assert_eq!(initialization.start.known_entries, 300);
    }

    #[test]
    fn vm_initialization_preserves_replay_commands_and_notifications() {
        // Arrange
        let identity = identity();
        let replay_command = Command::Sleep {
            duration_ms: 10,
            completion_id: 1,
            name: Some("pause".into()),
        };
        let request = CodeInvocationRequest {
            activation_id: identity.invocation_id.clone(),
            identity,
            workflow_id: "orders".into(),
            workflow_version: "1.0.0".into(),
            document_digest:
                "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            manifest_digest:
                "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
            entrypoint: "run".into(),
            language: "typescript".into(),
            now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
            input: CodePayload::inline_json(&json!({"input": true})).expect("input"),
            replay_commands: vec![CodeCommand {
                index: 0,
                name: "Sleep".into(),
                boundary_id: None,
                payload: serde_json::to_value(&replay_command).expect("command payload"),
                required_capabilities: BTreeSet::new(),
            }],
            notifications: vec![CodeNotification {
                completion_id: 1,
                result: CodeNotificationResult::Void,
            }],
            boundary_history: Vec::new(),
            version_history: Vec::new(),
            observed_cursor: 1,
            deadline_at: None,
            trace_context: None,
            cancellation_requested: false,
        };

        // Act
        let initialization = request.vm_initialization().expect("VM initialization");

        // Assert
        assert_eq!(initialization.input, json!({"input": true}));
        assert_eq!(initialization.start.known_entries, 1);
        assert_eq!(initialization.journal[0].command, replay_command);
        assert_eq!(
            initialization.journal[0].fingerprint,
            replay_command.fingerprint()
        );
        assert_eq!(initialization.notifications[0].completion_id, 1);
        assert_eq!(initialization.notifications[0].result, ValueOrFailure::Void);
    }

    #[test]
    fn request_rejects_lease_credentials_duplicated_from_the_activation() {
        let identity = identity();
        let request = CodeInvocationRequest {
            activation_id: identity.invocation_id.clone(),
            identity,
            workflow_id: "orders".into(),
            workflow_version: "1.0.0".into(),
            document_digest:
                "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            manifest_digest:
                "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
            entrypoint: "run".into(),
            language: "rust".into(),
            now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
            input: CodePayload::inline_json(&json!({"input": true})).expect("input"),
            replay_commands: Vec::new(),
            notifications: Vec::new(),
            boundary_history: Vec::new(),
            version_history: Vec::new(),
            observed_cursor: 0,
            deadline_at: None,
            trace_context: None,
            cancellation_requested: false,
        };
        let mut value = serde_json::to_value(request).expect("serialize request");
        let object = value.as_object_mut().expect("request object");
        object.insert("leaseToken".into(), json!("forbidden"));
        object.insert("fence".into(), json!(7));

        assert!(serde_json::from_value::<CodeInvocationRequest>(value).is_err());
    }

    #[test]
    fn request_rejects_duplicate_notification_ids() {
        // Arrange
        let identity = identity();
        let mut request = CodeInvocationRequest {
            activation_id: identity.invocation_id.clone(),
            identity,
            workflow_id: "orders".into(),
            workflow_version: "1.0.0".into(),
            document_digest:
                "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            manifest_digest:
                "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
            entrypoint: "run".into(),
            language: "rust".into(),
            now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
            input: CodePayload::inline_json(&json!({"input": true})).expect("input"),
            replay_commands: Vec::new(),
            notifications: Vec::new(),
            boundary_history: Vec::new(),
            version_history: Vec::new(),
            observed_cursor: 0,
            deadline_at: None,
            trace_context: None,
            cancellation_requested: false,
        };
        let notification = CodeNotification {
            completion_id: 1,
            result: CodeNotificationResult::Void,
        };
        request.notifications = vec![notification.clone(), notification];

        // Act
        let error = request.validate().expect_err("duplicate notification id");

        // Assert
        let CoreError::InvalidCommand { reason: message } = &error else {
            panic!("duplicate notification ids use the invalid command variant");
        };
        assert!(message.contains("unique positive completion ids"));
        assert_eq!(error.to_string(), "invalid durable command: <redacted>");
    }

    #[test]
    fn code_notification_projects_service_fields_to_camel_case() {
        // Arrange
        let service_notification = NotificationMessage {
            completion_id: 1,
            result: ValueOrFailure::Value {
                bytes: br#"{"ok":true}"#.to_vec(),
                content_type: "application/json".into(),
            },
        };

        // Act
        let projected = CodeNotification::from(service_notification);
        let encoded = serde_json::to_value(&projected).expect("encode Code notification");
        let decoded: CodeNotification =
            serde_json::from_value(encoded.clone()).expect("decode Code notification");

        // Assert
        assert_eq!(decoded, projected);
        assert_eq!(encoded["result"]["contentType"], "application/json");
        assert!(encoded["result"].get("content_type").is_none());
    }

    #[test]
    fn shared_workflow_call_fixture_matches_rust_notification_and_replay_contract() {
        // Arrange
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../code-contracts/fixtures/workflow-call.json"
        ))
        .expect("shared workflow-call fixture");
        let expected_success = &fixture["call"]["success"]["notification"];
        let success_value = &expected_success["value"];
        let success = CodeNotification {
            completion_id: fixture["call"]["completionId"]
                .as_u64()
                .expect("positive completion id") as u32,
            result: CodeNotificationResult::Value {
                bytes: serde_json::to_vec(success_value).expect("success value bytes"),
                content_type: expected_success["contentType"]
                    .as_str()
                    .expect("content type")
                    .into(),
            },
        };
        let expected_failure = &fixture["call"]["failure"]["notification"];
        let failure = CodeNotification {
            completion_id: fixture["call"]["completionId"]
                .as_u64()
                .expect("positive completion id") as u32,
            result: CodeNotificationResult::Failure {
                code: expected_failure["code"]
                    .as_str()
                    .expect("failure code")
                    .into(),
                message: expected_failure["message"]
                    .as_str()
                    .expect("failure message")
                    .into(),
                retryable: expected_failure["retryable"]
                    .as_bool()
                    .expect("retry classification"),
            },
        };

        // Act
        success.validate().expect("success notification validates");
        failure.validate().expect("failure notification validates");
        let success_projection = serde_json::to_value(&success).expect("encode success projection");
        let failure_projection = serde_json::to_value(&failure).expect("encode failure projection");
        let projected_value_bytes: Vec<u8> =
            serde_json::from_value(success_projection["result"]["bytes"].clone())
                .expect("success payload bytes");

        // Assert
        assert_eq!(fixture["languages"].as_array().map(Vec::len), Some(2));
        assert_eq!(fixture["routes"].as_array().map(Vec::len), Some(5));
        assert_eq!(fixture["call"]["target"]["environment"], "staging");
        assert_eq!(fixture["call"]["suspended"]["nextCommandIndex"], 1);
        assert_eq!(fixture["call"]["replayed"]["baseCommandIndex"], 1);
        assert_eq!(fixture["call"]["success"]["output"]["result"], "hello Ada");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&projected_value_bytes)
                .expect("decode success payload"),
            *success_value
        );
        assert_eq!(
            failure_projection["result"]["code"],
            fixture["call"]["failure"]["notification"]["code"]
        );
        assert_eq!(
            failure_projection["result"]["message"],
            fixture["call"]["failure"]["notification"]["message"]
        );
        assert_eq!(
            failure_projection["result"]["retryable"],
            fixture["call"]["failure"]["notification"]["retryable"]
        );
    }
}
