use crate::domain::context::{EntityRef, ExecutionContext, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{ErrorEvent, FencingToken, StateCommit};
use crate::domain::utils::MAX_DEPTH;
use crate::domain::workflow::DepthError;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::time::Duration;

use crate::entity::{EntityMutation, LockHolder};
/// Schema version of queued entity-command records.
pub const ENTITY_COMMAND_SCHEMA_VERSION: i32 = 1;
/// Schema version of completed-command outbox records.
pub const ENTITY_COMMAND_OUTBOX_SCHEMA_VERSION: i32 = 1;
/// Default maximum number of entries kept in one entity inbox.
pub const DEFAULT_MAX_INBOX_ENTRIES: usize = 1_024;
/// Default number of terminal command records retained per entity.
pub const DEFAULT_MAX_TERMINAL_HISTORY: usize = 64;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Durable command queued for execution against one entity.
pub struct EntityCommand {
    /// Execution context supplied by the caller.
    pub context: ExecutionContext,
    /// Current state of the command.
    pub status: CommandStatus,
    /// Schema version used to encode the command.
    pub schema_version: i32,
    /// Caller-supplied idempotency identifier.
    pub command_id: String,
    /// Entity that owns the command.
    pub entity: EntityRef,
    /// Entity handler to invoke.
    pub handler: String,
    /// JSON payload passed to the handler.
    pub input: Value,
    /// Sequence assigned by the entity inbox after admission.
    pub seq: u64,
    /// Time at which the command entered the inbox.
    pub enqueued_at: DateTime<Utc>,
    /// Earliest time at which a retry may run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<DateTime<Utc>>,
    /// Optional time after which the command may no longer run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    /// Optional lock holder preferred for this command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_holder: Option<LockHolder>,
}

impl EntityCommand {
    /// Creates a command using the current UTC time as its enqueue time.
    pub fn new(entity: EntityRef, handler: impl Into<String>, input: Value) -> Self {
        Self::new_at(entity, handler, input, Utc::now())
    }

    /// Creates a command with an explicit enqueue timestamp.
    pub fn new_at(
        entity: EntityRef,
        handler: impl Into<String>,
        input: Value,
        enqueued_at: DateTime<Utc>,
    ) -> Self {
        Self {
            schema_version: ENTITY_COMMAND_SCHEMA_VERSION,
            entity,
            handler: handler.into(),
            input,
            command_id: String::new(),
            seq: 0,
            enqueued_at,
            run_at: None,
            expires_at: None,
            preferred_holder: None,
            context: ExecutionContext::default(),
            status: CommandStatus::Pending,
        }
    }

    /// Sets the caller-supplied idempotency identifier.
    pub fn with_command_id(mut self, command_id: impl Into<String>) -> Self {
        self.command_id = command_id.into();
        self
    }

    /// Sets the execution context for the command.
    pub fn with_context(mut self, context: ExecutionContext) -> Self {
        self.context = context;
        self
    }

    /// Sets the earliest time at which the command may run.
    pub fn with_run_at(mut self, run_at: DateTime<Utc>) -> Self {
        self.run_at = Some(run_at);
        self
    }

    /// Sets the time after which the command may no longer run.
    pub fn with_expires_at(mut self, expires_at: DateTime<Utc>) -> Self {
        self.expires_at = Some(expires_at);
        self
    }

    /// Sets the lock holder preferred for this command.
    pub fn with_preferred_holder(mut self, holder: LockHolder) -> Self {
        self.preferred_holder = Some(holder);
        self
    }

    /// Returns this command as a continuation for the supplied lock holder.
    pub fn continuation_for(self, holder: LockHolder) -> Self {
        self.with_preferred_holder(holder)
    }

    /// Validates the command before inbox admission.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema_version != ENTITY_COMMAND_SCHEMA_VERSION {
            return Err(CoreError::UnsupportedSchema(self.schema_version));
        }
        self.entity.validate()?;
        if self.command_id.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "entity command_id is required".into(),
            });
        }
        if self.command_id.len() > 256 {
            return Err(CoreError::InvalidCommand {
                reason: "entity command_id exceeds 256 bytes".into(),
            });
        }
        if self.handler.trim().is_empty() || self.handler.len() > 256 {
            return Err(CoreError::InvalidCommand {
                reason: "entity command handler must contain 1..=256 bytes".into(),
            });
        }
        DepthError::guard_depth(&self.input).map_err(|error| CoreError::PayloadTooDeep {
            limit: "maxDepth".into(),
            measured: error.max_depth.saturating_add(1),
            max: MAX_DEPTH,
        })?;
        if let Some(holder) = &self.preferred_holder {
            holder.validate()?;
        }
        if let Some(expires_at) = self.expires_at {
            if expires_at <= self.enqueued_at {
                return Err(CoreError::InvalidCommand {
                    reason: "entity command expiry must be after enqueue time".into(),
                });
            }
            if self.run_at.is_some_and(|run_at| run_at >= expires_at) {
                return Err(CoreError::InvalidCommand {
                    reason: "entity command retry time must be before expiry".into(),
                });
            }
        }
        self.context.validate()?;
        if self.seq != 0 {
            return Err(CoreError::InvalidCommand {
                reason: "entity command sequence is assigned by the inbox".into(),
            });
        }
        if !matches!(self.status, CommandStatus::Pending) {
            return Err(CoreError::InvalidCommand {
                reason: "a new entity command must be pending".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
/// Lifecycle state and result of an entity command.
pub enum CommandStatus {
    /// Command is waiting to be claimed by a worker.
    Pending,
    /// Command is currently leased to a handler.
    Running {
        /// Identity of the handler holding the lease.
        holder: String,
        /// Time after which the lease may be reclaimed.
        lease_expires_at: DateTime<Utc>,
    },
    /// Command completed and committed its entity mutation.
    Succeeded {
        /// Handler result returned to the caller.
        result: Value,
        /// Entity revision produced by the command.
        revision: i64,
        /// Time at which the command completed.
        completed_at: DateTime<Utc>,
    },
    /// Command failed with a structured error.
    Failed {
        /// Error returned by the handler or runtime.
        error: ErrorEvent,
        /// Time at which the command failed.
        completed_at: DateTime<Utc>,
    },
    /// Command was cancelled before completion.
    Cancelled {
        /// Reason supplied for cancellation.
        reason: String,
        /// Time at which the command was cancelled.
        completed_at: DateTime<Utc>,
    },
}

impl CommandStatus {
    /// Returns whether the command is no longer eligible to run.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded { .. } | Self::Failed { .. } | Self::Cancelled { .. }
        )
    }

    /// Returns the handler result when the command succeeded.
    pub fn result(&self) -> Option<&Value> {
        match self {
            Self::Succeeded { result, .. } => Some(result),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Receipt returned when an entity command is admitted or queried.
pub struct CommandReceipt {
    /// Caller-supplied command identifier.
    pub command_id: String,
    /// Sequence assigned by the entity inbox.
    pub seq: u64,
    /// Whether this receipt corresponds to a duplicate admission request.
    pub duplicate: bool,
    /// Current command state.
    pub status: CommandStatus,
    /// Successful handler result, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Command claimed for execution under a fencing token and lease.
pub struct LeasedCommand {
    /// Admitted command payload.
    pub command: EntityCommand,
    /// Token that prevents stale handlers from committing.
    pub fencing_token: FencingToken,
    /// Time at which the handler lease expires.
    pub lease_expires_at: DateTime<Utc>,
    /// Number of times the command has been claimed.
    pub attempt: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Durable outbox event emitted after a command successfully commits.
pub struct EntityCommandCompleted {
    /// Schema version used to encode the event.
    pub schema_version: i32,
    /// Stable idempotency identifier for event delivery.
    pub event_id: String,
    /// Entity whose command completed.
    pub entity: EntityRef,
    /// Caller-supplied command identifier.
    pub command_id: String,
    /// Sequence assigned to the command by the inbox.
    pub seq: u64,
    /// Entity state revision produced by the command.
    pub state_revision: i64,
    /// Result value returned by the handler.
    pub result: Value,
    /// Time at which the completion was committed.
    pub occurred_at: DateTime<Utc>,
}

impl EntityCommandCompleted {
    /// Creates the completion event associated with a committed command.
    pub fn new(
        command: &EntityCommand,
        state_revision: i64,
        result: Value,
        occurred_at: DateTime<Utc>,
    ) -> Self {
        Self {
            schema_version: ENTITY_COMMAND_OUTBOX_SCHEMA_VERSION,
            event_id: EntityCommand::completion_event_id(command),
            entity: command.entity.clone(),
            command_id: command.command_id.clone(),
            seq: command.seq,
            state_revision,
            result,
            occurred_at,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
/// Monotonic delivery token for one entity outbox lease.
pub struct EntityOutboxDeliveryToken(pub u64);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Consumer identity and lease expiry for an outbox delivery.
pub struct EntityOutboxLease {
    /// Consumer that currently owns the event lease.
    pub consumer_id: String,
    /// Token required to acknowledge this delivery.
    pub delivery_token: EntityOutboxDeliveryToken,
    /// Time at which another consumer may reclaim the event.
    pub lease_expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Persisted completion event and its current outbox delivery state.
pub struct EntityCommandOutboxRecord {
    /// Completion event awaiting consumer delivery.
    pub event: EntityCommandCompleted,
    /// Current delivery lease, if the event is claimed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<EntityOutboxLease>,
    /// Next token assigned to a delivery lease.
    #[serde(default)]
    pub next_delivery_token: u64,
}

impl EntityCommandOutboxRecord {
    /// Creates an unleased outbox record for a completion event.
    pub fn new(event: EntityCommandCompleted) -> Self {
        Self {
            event,
            lease: None,
            next_delivery_token: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Completion event claimed by an outbox consumer.
pub struct LeasedEntityCommandEvent {
    /// Durable command completion event.
    pub event: EntityCommandCompleted,
    /// Token required to acknowledge this delivery.
    pub delivery_token: EntityOutboxDeliveryToken,
    /// Time at which another consumer may reclaim the event.
    pub lease_expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Fenced mutation and result submitted when an entity command completes.
pub struct CommandCompletion {
    /// Identifier of the command being completed.
    pub command_id: String,
    /// Fencing token issued when the command was claimed.
    pub fencing_token: FencingToken,
    /// Entity state mutation committed with the result.
    pub mutation: EntityMutation,
    /// Result returned by the entity handler.
    pub result: Value,
    /// Whether the entity lock should be released after commit.
    pub release_lock: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
/// Action selected after an entity command handler fails.
pub enum RetryDecision {
    /// Retry immediately or at the optional timestamp.
    Retry {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        /// Earliest timestamp for the next attempt.
        run_at: Option<DateTime<Utc>>,
    },
    /// Pause the command until it is explicitly resumed.
    Pause {
        /// Reason recorded for the paused command.
        reason: String,
    },
    /// Mark the command as terminally failed.
    Fail,
}

impl RetryDecision {
    /// Requests an immediate retry.
    pub fn retry() -> Self {
        Self::Retry { run_at: None }
    }

    /// Requests a retry no earlier than the supplied time.
    pub fn retry_at(run_at: DateTime<Utc>) -> Self {
        Self::Retry {
            run_at: Some(run_at),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Current counts and sequence capacity for an entity command inbox.
pub struct InboxStats {
    /// Commands waiting to run.
    pub pending: usize,
    /// Commands currently leased to handlers.
    pub running: usize,
    /// Commands in a terminal state.
    pub terminal: usize,
    /// Total command records in the inbox.
    pub total: usize,
    /// Maximum number of command records accepted by the inbox.
    pub capacity: usize,
    /// Next sequence number to assign.
    pub next_seq: u64,
    /// Completion events waiting for outbox delivery.
    pub outbox_pending: usize,
}

#[async_trait]
/// Durable inbox operations for admitting, claiming, and completing entity commands.
pub trait EntityInboxPort: Send + Sync {
    /// Admits a command idempotently and returns its receipt.
    async fn enqueue(
        &self,
        ctx: &NodeContext,
        command: EntityCommand,
    ) -> Result<CommandReceipt, CoreError>;

    /// Looks up an existing command receipt by its idempotency identifier.
    async fn lookup(
        &self,
        _ctx: &NodeContext,
        _entity: &EntityRef,
        _command_id: &str,
    ) -> Result<Option<CommandReceipt>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "entity inbox lookup".into(),
        })
    }

    /// Claims one command by identifier under a time-bounded fencing lease.
    async fn claim(
        &self,
        _ctx: &NodeContext,
        _entity: &EntityRef,
        _command_id: &str,
        _holder: &str,
        _lease: Duration,
    ) -> Result<Option<LeasedCommand>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "entity inbox claim".into(),
        })
    }

    /// Claims the next eligible command for the supplied entity and holder.
    async fn next(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
        holder: &str,
        lease: Duration,
    ) -> Result<Option<LeasedCommand>, CoreError>;

    /// Claims the next command for a typed lock holder.
    async fn next_for_holder(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
        holder: LockHolder,
        lease: Duration,
    ) -> Result<Option<LeasedCommand>, CoreError> {
        self.next(ctx, entity, &holder.describe(), lease).await
    }

    /// Commits the command result and its entity mutation atomically.
    async fn complete(
        &self,
        ctx: &NodeContext,
        completion: CommandCompletion,
    ) -> Result<StateCommit, CoreError>;

    /// Applies the selected retry, pause, or terminal-failure decision.
    async fn fail(
        &self,
        ctx: &NodeContext,
        command_id: &str,
        error: ErrorEvent,
        retry: RetryDecision,
    ) -> Result<(), CoreError>;

    /// Cancels a pending command and returns whether it was changed.
    async fn cancel(
        &self,
        ctx: &NodeContext,
        command_id: &str,
        reason: &str,
    ) -> Result<bool, CoreError>;

    /// Returns inbox and outbox counts for an entity.
    async fn stats(&self, ctx: &NodeContext, entity: &EntityRef) -> Result<InboxStats, CoreError>;
}

#[async_trait]
/// Leasing and acknowledgement operations for completed-command outbox events.
pub trait EntityCommandOutboxPort: Send + Sync {
    /// Claims up to `limit` completion events for a consumer.
    async fn lease_outbox(
        &self,
        ctx: &NodeContext,
        consumer_id: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<LeasedEntityCommandEvent>, CoreError>;

    /// Acknowledges delivery using the matching lease token.
    async fn ack_outbox(
        &self,
        ctx: &NodeContext,
        event_id: &str,
        delivery_token: EntityOutboxDeliveryToken,
    ) -> Result<(), CoreError>;
}

impl EntityCommand {
    /// Derives the stable event identifier for a completed command.
    pub fn completion_event_id(command: &EntityCommand) -> String {
        let mut digest = Sha256::new();
        digest.update(command.entity.canonical().as_bytes());
        digest.update([0]);
        digest.update(command.command_id.as_bytes());
        digest.update([0]);
        digest.update(command.seq.to_be_bytes());
        format!("entity_command_{}", hex::encode(digest.finalize()))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{EntityKey, EntityRef, ExecutionContext, ExecutionRef};
    use crate::domain::error::{ErrorCode, ErrorPhase};
    use crate::domain::state::{ErrorEvent, FencingToken};
    use serde_json::json;

    use crate::entity::command::{
        CommandCompletion, CommandReceipt, CommandStatus, DateTime,
        ENTITY_COMMAND_OUTBOX_SCHEMA_VERSION, ENTITY_COMMAND_SCHEMA_VERSION, EntityCommand,
        EntityCommandCompleted, EntityCommandOutboxRecord, EntityMutation,
        EntityOutboxDeliveryToken, EntityOutboxLease, InboxStats, LeasedCommand,
        LeasedEntityCommandEvent, LockHolder, RetryDecision, Utc,
    };

    fn entity() -> EntityRef {
        EntityRef::new(
            "org",
            "proj",
            "ns",
            "prod",
            "carts",
            EntityKey::new("cart-1").expect("key"),
        )
        .expect("entity")
    }

    fn at(second: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(second, 0).expect("timestamp")
    }

    fn error() -> ErrorEvent {
        ErrorEvent {
            code: ErrorCode::Internal,
            phase: ErrorPhase::NodeRun,
            message: "boom".into(),
            attempt: 1,
            behavior: None,
            next_attempt_at: None,
            details: Default::default(),
        }
    }

    fn holder() -> LockHolder {
        LockHolder::Invocation {
            execution: ExecutionRef::new("exec-1", "run-0").expect("execution"),
            invocation_id: "inv-1".into(),
        }
    }

    fn command() -> EntityCommand {
        EntityCommand::new(entity(), "charge", json!({"amount": 10}))
            .with_command_id("cmd-1")
            .with_run_at(at(30))
    }

    #[test]
    fn a_new_command_is_pending_and_carries_the_current_schema() {
        // Arrange
        let entity = entity();

        // Act
        let command = EntityCommand::new(entity.clone(), "charge", json!(1));

        // Assert
        assert_eq!(command.schema_version, ENTITY_COMMAND_SCHEMA_VERSION);
        assert_eq!(command.entity, entity);
        assert_eq!(command.seq, 0);
        assert!(command.run_at.is_none());
        assert!(command.expires_at.is_none());
        assert!(command.preferred_holder.is_none());
        assert!(matches!(command.status, CommandStatus::Pending));
    }

    #[test]
    fn a_command_created_at_an_authority_timestamp_is_serialization_stable() {
        // Arrange
        let entity = entity();
        let enqueued_at = at(100);

        // Act
        let command = EntityCommand::new_at(entity, "charge", json!(1), enqueued_at);

        // Assert
        assert_eq!(command.enqueued_at, enqueued_at);
        assert_eq!(command.enqueued_at, at(100));
    }

    #[test]
    fn the_builders_set_every_optional_field() {
        // Arrange
        let context = ExecutionContext::default();

        // Act
        let command = EntityCommand::new(entity(), "charge", json!(1))
            .with_command_id("cmd-1")
            .with_context(context.clone())
            .with_run_at(at(60))
            .with_expires_at(Utc::now() + chrono::Duration::seconds(60))
            .with_preferred_holder(holder());
        let continued = EntityCommand::new(entity(), "charge", json!(1))
            .with_command_id("cmd-2")
            .continuation_for(holder());

        // Assert
        assert_eq!(command.command_id, "cmd-1");
        assert_eq!(command.context.workflow_id, context.workflow_id);
        assert_eq!(command.run_at, Some(at(60)));
        assert!(command.expires_at.is_some());
        assert_eq!(command.preferred_holder, Some(holder()));
        assert_eq!(continued.preferred_holder, Some(holder()));
    }

    #[test]
    fn command_expiry_is_ordered_and_serialized() {
        let mut command = EntityCommand::new(entity(), "charge", json!(1))
            .with_command_id("cmd-expiry")
            .with_expires_at(Utc::now() + chrono::Duration::seconds(60));
        let wire = serde_json::to_value(&command).expect("serializes");

        assert!(command.validate().is_ok());
        assert!(wire.get("expiresAt").is_some());

        command.expires_at = Some(command.enqueued_at);
        assert!(command.validate().is_err());

        let mut retry_after_expiry = EntityCommand::new(entity(), "charge", json!(1))
            .with_command_id("cmd-retry-expiry")
            .with_expires_at(Utc::now() + chrono::Duration::seconds(60));
        retry_after_expiry.run_at = retry_after_expiry.expires_at;
        assert!(retry_after_expiry.validate().is_err());
    }

    #[test]
    fn a_command_rejects_every_shape_the_inbox_will_not_accept() {
        // Arrange
        let mut deep = json!("leaf");
        for _ in 0..200 {
            deep = json!({"nested": deep});
        }
        let cases = [
            EntityCommand {
                schema_version: ENTITY_COMMAND_SCHEMA_VERSION + 1,
                ..command()
            },
            EntityCommand {
                entity: EntityRef {
                    service: String::new(),
                    ..entity()
                },
                ..command()
            },
            EntityCommand {
                command_id: "  ".into(),
                ..command()
            },
            EntityCommand {
                command_id: "x".repeat(257),
                ..command()
            },
            EntityCommand {
                handler: " ".into(),
                ..command()
            },
            EntityCommand {
                handler: "x".repeat(257),
                ..command()
            },
            EntityCommand {
                input: deep,
                ..command()
            },
            EntityCommand {
                preferred_holder: Some(LockHolder::StateMutation {
                    mutation_id: String::new(),
                }),
                ..command()
            },
            EntityCommand {
                seq: 7,
                ..command()
            },
            EntityCommand {
                status: CommandStatus::Failed {
                    error: error(),
                    completed_at: at(1),
                },
                ..command()
            },
        ];

        // Act
        let accepted = command().validate();
        let rejected = cases.each_ref().map(|case| case.validate().is_err());

        // Assert
        assert!(accepted.is_ok());
        assert_eq!(rejected, [true; 10]);
    }

    #[test]
    fn only_a_settled_status_is_terminal_and_only_success_carries_a_result() {
        // Arrange
        let statuses = [
            CommandStatus::Pending,
            CommandStatus::Running {
                holder: "worker".into(),
                lease_expires_at: at(10),
            },
            CommandStatus::Succeeded {
                result: json!({"ok": true}),
                revision: 4,
                completed_at: at(20),
            },
            CommandStatus::Failed {
                error: error(),
                completed_at: at(20),
            },
            CommandStatus::Cancelled {
                reason: "stop".into(),
                completed_at: at(20),
            },
        ];

        // Act
        let terminal = statuses.each_ref().map(CommandStatus::is_terminal);
        let results = statuses.each_ref().map(|status| status.result().cloned());

        // Assert
        assert_eq!(terminal, [false, false, true, true, true]);
        assert_eq!(results[2], Some(json!({"ok": true})));
        assert!(results[0].is_none());
        assert!(results[3].is_none());
    }

    #[test]
    fn a_completion_event_is_derived_from_the_command_identity() {
        // Arrange
        let command = command();
        let other = EntityCommand {
            command_id: "cmd-2".into(),
            ..command.clone()
        };

        // Act
        let event = EntityCommandCompleted::new(&command, 9, json!({"ok": true}), at(50));
        let again = EntityCommandCompleted::new(&command, 9, json!({"ok": true}), at(50));
        let different = EntityCommandCompleted::new(&other, 9, json!({"ok": true}), at(50));

        // Assert
        assert_eq!(event.event_id, again.event_id);
        assert_ne!(event.event_id, different.event_id);
        assert!(event.event_id.starts_with("entity_command_"));
        assert_eq!(event.schema_version, ENTITY_COMMAND_OUTBOX_SCHEMA_VERSION);
        assert_eq!(event.command_id, "cmd-1");
        assert_eq!(event.state_revision, 9);
        assert_eq!(event.occurred_at, at(50));
    }

    #[test]
    fn a_new_outbox_record_starts_unleased() {
        // Arrange
        let event = EntityCommandCompleted::new(&command(), 1, json!(null), at(1));

        // Act
        let record = EntityCommandOutboxRecord::new(event.clone());

        // Assert
        assert_eq!(record.event, event);
        assert!(record.lease.is_none());
        assert_eq!(record.next_delivery_token, 0);
    }

    #[test]
    fn a_retry_decision_carries_its_schedule_on_the_wire() {
        // Arrange
        let immediate = RetryDecision::retry();
        let scheduled = RetryDecision::retry_at(at(90));
        let paused = RetryDecision::Pause {
            reason: "operator".into(),
        };

        // Act
        let immediate_wire = serde_json::to_value(&immediate).expect("serializes");
        let scheduled_wire = serde_json::to_value(&scheduled).expect("serializes");
        let paused_wire = serde_json::to_value(&paused).expect("serializes");
        let failed_wire = serde_json::to_value(RetryDecision::Fail).expect("serializes");

        // Assert
        assert_eq!(immediate, RetryDecision::Retry { run_at: None });
        assert_eq!(immediate_wire["kind"], "retry");
        assert!(immediate_wire.get("runAt").is_none());
        assert_eq!(scheduled_wire["run_at"], json!("1970-01-01T00:01:30Z"));
        assert_eq!(paused_wire["reason"], "operator");
        assert_eq!(failed_wire["kind"], "fail");
    }

    #[test]
    fn the_inbox_wire_types_round_trip_in_camel_case() {
        // Arrange
        let receipt = CommandReceipt {
            command_id: "cmd-1".into(),
            seq: 3,
            duplicate: true,
            status: CommandStatus::Pending,
            result: None,
        };
        let lease = EntityOutboxLease {
            consumer_id: "consumer-1".into(),
            delivery_token: EntityOutboxDeliveryToken(7),
            lease_expires_at: at(120),
        };
        let stats = InboxStats {
            pending: 1,
            running: 2,
            terminal: 3,
            total: 6,
            capacity: 10,
            next_seq: 7,
            outbox_pending: 1,
        };

        // Act
        let receipt_wire = serde_json::to_value(&receipt).expect("serializes");
        let lease_wire = serde_json::to_value(&lease).expect("serializes");
        let decoded: EntityOutboxLease =
            serde_json::from_value(lease_wire.clone()).expect("decodes");
        let stats_wire = serde_json::to_value(&stats).expect("serializes");

        // Assert
        assert_eq!(receipt_wire["commandId"], "cmd-1");
        assert!(receipt_wire.get("result").is_none());
        assert_eq!(lease_wire["deliveryToken"], 7);
        assert_eq!(decoded.delivery_token, EntityOutboxDeliveryToken(7));
        assert_eq!(stats_wire["outboxPending"], 1);
    }

    #[test]
    fn the_leased_wire_types_carry_their_fence_and_deadline() {
        // Arrange
        let leased = LeasedCommand {
            command: command(),
            fencing_token: FencingToken(4),
            lease_expires_at: at(60),
            attempt: 2,
        };
        let event = LeasedEntityCommandEvent {
            event: EntityCommandCompleted::new(&command(), 1, json!(null), at(1)),
            delivery_token: EntityOutboxDeliveryToken(9),
            lease_expires_at: at(60),
        };
        let completion = CommandCompletion {
            command_id: "cmd-1".into(),
            fencing_token: FencingToken(4),
            mutation: EntityMutation {
                entity: entity(),
                expected_revision: 0,
                fencing_token: FencingToken(4),
                state: Default::default(),
            },
            result: json!({"ok": true}),
            release_lock: true,
        };

        // Act
        let leased_wire = serde_json::to_value(&leased).expect("serializes");
        let event_wire = serde_json::to_value(&event).expect("serializes");
        let completion_wire = serde_json::to_value(&completion).expect("serializes");

        // Assert
        assert_eq!(leased_wire["attempt"], 2);
        assert_eq!(event_wire["deliveryToken"], 9);
        assert_eq!(completion_wire["releaseLock"], true);
    }
}
