use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep as TimeSleep;
use tokio_util::sync::CancellationToken as SyncCancellationToken;

use futures::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::contracts::entity::{
    CommandCompletion, CommandReceipt, CommandStatus, EntityLockRenewal, EntityMutation,
    LeasedCommand, RetryDecision,
};
use crate::contracts::entity::{EntityInboxPort, EntityLockRequest};
use crate::contracts::ports::{
    EntityHandlerPort, EntityInvocationPort, EntityInvocationReceipt, EntityInvocationRequest,
    EntityStorePort,
};
use crate::domain::context::ExecutionRef;
use crate::domain::context::NodeContext;
use crate::domain::context::{EntityAccess, InvocationTarget};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
use crate::domain::state::{ErrorEvent, FencingToken};
use crate::entity::{EntityCommand, EntityRef, LockHolder};

const ENTITY_LOCK_LEASE: Duration = Duration::from_secs(30);
const ENTITY_MAX_ATTEMPTS: u32 = 3;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntityInvocationResult {
    pub status: EntityInvocationStatus,
    pub revision: i64,
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EntityInvocationStatus {
    Created,
    Queued,
    Deduplicated,
}

#[derive(Clone)]
pub struct EntityInvoker {
    pub store: Arc<dyn EntityStorePort>,
    pub inbox: Arc<dyn EntityInboxPort>,
    pub handler: Arc<dyn EntityHandlerPort>,
}

#[async_trait::async_trait]
impl EntityInvocationPort for EntityInvoker {
    async fn invoke(
        &self,
        ctx: &NodeContext,
        target: &InvocationTarget,
        input: Value,
        execution: ExecutionRef,
        invocation_id: String,
    ) -> Result<EntityInvocationReceipt, CoreError> {
        EntityInvoker::invoke(self, ctx, target, input, execution, invocation_id)
            .await
            .map(|result| EntityInvocationReceipt {
                status: serde_json::to_value(result.status)
                    .unwrap_or(Value::String("created".into()))
                    .as_str()
                    .unwrap_or("created")
                    .to_owned(),
                revision: result.revision,
                output: result.output,
                command_id: result.command_id,
            })
    }
}

impl EntityInvoker {
    pub async fn invoke(
        &self,
        ctx: &NodeContext,
        target: &InvocationTarget,
        input: Value,
        execution: ExecutionRef,
        invocation_id: String,
    ) -> Result<EntityInvocationResult, CoreError> {
        target.validate()?;
        let InvocationTarget::Entity {
            organization_id,
            project_id,
            environment,
            service,
            key,
            handler,
            access,
            scope,
        } = target
        else {
            return Err(CoreError::InvalidCommand {
                reason: "entity invoker requires an entity target".into(),
            });
        };
        let namespace = scope
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| "default".into());
        let entity = EntityRef::new(
            organization_id.clone(),
            project_id.clone(),
            namespace,
            environment.clone(),
            service.clone(),
            key.clone(),
        )?;

        if matches!(access, EntityAccess::Exclusive) {
            match self.inbox.lookup(ctx, &entity, &invocation_id).await {
                Ok(Some(receipt)) => return Ok(Self::from_receipt(receipt)),
                Ok(None) | Err(CoreError::AdapterNotConfigured { .. }) => {}
                Err(error) => return Err(error),
            }
        }

        if matches!(access, EntityAccess::Shared) {
            let current = self.store.read(ctx, &entity).await?.unwrap_or_default();
            let handled = AssertUnwindSafe(self.handler.invoke(
                ctx,
                EntityInvocationRequest {
                    entity,
                    handler: handler.clone(),
                    access: *access,
                    input,
                    execution,
                    invocation_id,
                    revision: current.1,
                    state: current.0.clone(),
                },
            ))
            .catch_unwind()
            .await;
            let handled = match handled {
                Ok(Ok(result)) => result,
                Ok(Err(error)) => return Err(error),
                Err(_) => {
                    return Err(CoreError::Message {
                        message: "entity handler panicked".into(),
                    });
                }
            };
            if handled.state != current.0 {
                return Err(CoreError::InvalidCommand {
                    reason: "entity queries cannot mutate state".into(),
                });
            }
            return Ok(EntityInvocationResult {
                status: EntityInvocationStatus::Created,
                revision: current.1,
                output: handled.output,
                command_id: None,
            });
        }

        let mut command_context = ctx.execution.clone();
        command_context.execution = execution.clone();
        command_context.invocation_id = invocation_id.clone();
        let command =
            EntityCommand::new_at(entity.clone(), handler.clone(), input, ctx.authority_now())
                .with_command_id(invocation_id.clone())
                .with_context(command_context)
                .with_preferred_holder(LockHolder::Invocation {
                    execution: execution.clone(),
                    invocation_id: invocation_id.clone(),
                });
        let receipt = self.inbox.enqueue(ctx, command).await?;
        if receipt.duplicate {
            return Ok(Self::from_receipt(receipt));
        }

        let holder = LockHolder::Invocation {
            execution: execution.clone(),
            invocation_id: invocation_id.clone(),
        };
        let Some(lock) = self
            .store
            .acquire(
                ctx,
                EntityLockRequest {
                    entity: entity.clone(),
                    holder: holder.clone(),
                    now: ctx.authority_now(),
                    lease: ENTITY_LOCK_LEASE,
                    fencing_token: None,
                },
            )
            .await?
        else {
            let revision = self
                .store
                .read(ctx, &entity)
                .await?
                .map(|(_, revision)| revision)
                .unwrap_or_default();
            let status = if receipt.duplicate {
                EntityInvocationStatus::Deduplicated
            } else {
                EntityInvocationStatus::Queued
            };
            return Ok(EntityInvocationResult {
                status,
                revision,
                output: receipt.result,
                command_id: Some(receipt.command_id),
            });
        };

        let leased = match self
            .inbox
            .claim(
                ctx,
                &entity,
                &invocation_id,
                &holder.describe(),
                ENTITY_LOCK_LEASE,
            )
            .await
        {
            Ok(leased) => leased,
            Err(error) => {
                let _ = self.store.release(ctx, &entity, &lock.fencing_token).await;
                return Err(error);
            }
        };
        let Some(leased) = leased else {
            self.store
                .release(ctx, &entity, &lock.fencing_token)
                .await?;
            if let Some(receipt) = self.inbox.lookup(ctx, &entity, &invocation_id).await? {
                return Ok(Self::from_receipt(receipt));
            }
            return Ok(EntityInvocationResult {
                status: EntityInvocationStatus::Queued,
                revision: self
                    .store
                    .read(ctx, &entity)
                    .await?
                    .map(|(_, revision)| revision)
                    .unwrap_or_default(),
                output: receipt.result,
                command_id: Some(receipt.command_id),
            });
        };

        return self.execute_leased(ctx, leased, holder).await;
    }

    async fn execute_leased(
        &self,
        ctx: &NodeContext,
        leased: LeasedCommand,
        holder: LockHolder,
    ) -> Result<EntityInvocationResult, CoreError> {
        let command = leased.command;
        let execution = match command
            .context
            .execution_ref()
            .or_else(|_| ctx.execution.execution_ref())
        {
            Ok(execution) => execution,
            Err(error) => {
                self.fail_command(ctx, &command, leased.attempt, &error)
                    .await;
                return Err(error);
            }
        };
        let fencing_token = leased.fencing_token.clone();
        let renew_cancel = SyncCancellationToken::new();
        let renewer = {
            let store = Arc::clone(&self.store);
            let context = ctx.clone();
            let entity = command.entity.clone();
            let fencing_token = fencing_token.clone();
            let cancel = renew_cancel.clone();
            tokio::spawn(async move {
                let interval = ENTITY_LOCK_LEASE / 3;
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = TimeSleep(interval) => {
                            let renewed = store.renew(
                                &context,
                                EntityLockRenewal {
                                    entity: entity.clone(),
                                    holder: holder.clone(),
                                    fencing_token: fencing_token.clone(),
                                    now: context.authority_now(),
                                    lease: ENTITY_LOCK_LEASE,
                                },
                            ).await;
                            if !matches!(renewed, Ok(Some(_))) {
                                break;
                            }
                        }
                    }
                }
            })
        };
        let handler_context = ctx.with_execution(
            &execution,
            format!("entity-command:{}", command.command_id),
            &command.context,
        );

        if handler_context.is_cancelled() {
            self.cancel_command(ctx, &command, &fencing_token, "entity invocation cancelled")
                .await;
            renew_cancel.cancel();
            let _ = renewer.await;
            return Err(CoreError::Message {
                message: "entity invocation cancelled".into(),
            });
        }
        if handler_context
            .execution
            .deadline_at
            .is_some_and(|deadline| handler_context.now() >= deadline)
        {
            self.cancel_command(
                ctx,
                &command,
                &fencing_token,
                "entity invocation deadline expired",
            )
            .await;
            renew_cancel.cancel();
            let _ = renewer.await;
            return Err(CoreError::Message {
                message: "entity invocation deadline expired".into(),
            });
        }

        if command
            .expires_at
            .is_some_and(|expires_at| handler_context.now() >= expires_at)
        {
            self.expire_command(ctx, &command, leased.attempt).await;
            renew_cancel.cancel();
            let _ = renewer.await;
            return Err(CoreError::InvalidCommand {
                reason: "entity command expired".into(),
            });
        }

        let current = match self.store.read(&handler_context, &command.entity).await {
            Ok(Some(current)) => current,
            Ok(None) => (Default::default(), 0),
            Err(error) => {
                self.fail_command(ctx, &command, leased.attempt, &error)
                    .await;
                renew_cancel.cancel();
                let _ = renewer.await;
                return Err(error);
            }
        };
        if command
            .expires_at
            .is_some_and(|expires_at| handler_context.now() >= expires_at)
        {
            self.expire_command(ctx, &command, leased.attempt).await;
            renew_cancel.cancel();
            let _ = renewer.await;
            return Err(CoreError::InvalidCommand {
                reason: "entity command expired".into(),
            });
        }

        let handled = AssertUnwindSafe(self.handler.invoke(
            &handler_context,
            EntityInvocationRequest {
                entity: command.entity.clone(),
                handler: command.handler.clone(),
                access: EntityAccess::Exclusive,
                input: command.input.clone(),
                execution,
                invocation_id: command.command_id.clone(),
                revision: current.1,
                state: current.0,
            },
        ))
        .catch_unwind()
        .await;
        let handled = match handled {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => {
                self.fail_command(ctx, &command, leased.attempt, &error)
                    .await;
                renew_cancel.cancel();
                let _ = renewer.await;
                return Err(error);
            }
            Err(_) => {
                let error = CoreError::Message {
                    message: "entity handler panicked".into(),
                };
                self.fail_command(ctx, &command, leased.attempt, &error)
                    .await;
                renew_cancel.cancel();
                let _ = renewer.await;
                return Err(error);
            }
        };
        if command
            .expires_at
            .is_some_and(|expires_at| handler_context.now() >= expires_at)
        {
            self.expire_command(ctx, &command, leased.attempt).await;
            renew_cancel.cancel();
            let _ = renewer.await;
            return Err(CoreError::InvalidCommand {
                reason: "entity command expired".into(),
            });
        }
        let output = handled.output.unwrap_or(Value::Null);
        let completion = self
            .inbox
            .complete(
                &handler_context,
                EntityCompletion {
                    command_id: command.command_id.clone(),
                    fencing_token: leased.fencing_token,
                    mutation: EntityMutation {
                        entity: command.entity.clone(),
                        expected_revision: current.1,
                        fencing_token: fencing_token.clone(),
                        state: handled.state,
                    },
                    result: output.clone(),
                    release_lock: true,
                },
            )
            .await;

        let committed = match completion {
            Ok(committed) => committed,
            Err(error) => {
                self.fail_command(&handler_context, &command, leased.attempt, &error)
                    .await;
                renew_cancel.cancel();
                let _ = renewer.await;
                return Err(error);
            }
        };
        renew_cancel.cancel();
        let _ = renewer.await;
        Ok(EntityInvocationResult {
            status: EntityInvocationStatus::Created,
            revision: committed.revision,
            output: Some(output),
            command_id: Some(command.command_id),
        })
    }

    async fn fail_command(
        &self,
        ctx: &NodeContext,
        command: &EntityCommand,
        attempt: u32,
        error: &CoreError,
    ) {
        if self
            .inbox
            .fail(
                ctx,
                &command.command_id,
                entity_error_event(error, attempt),
                retry_for_attempt(attempt),
            )
            .await
            .is_err()
            && let Ok(Some(state)) = self.store.load(ctx, &command.entity).await
            && let Some(lock) = state.lock
        {
            let _ = self
                .store
                .release(ctx, &command.entity, &lock.fencing_token)
                .await;
        }
    }

    async fn expire_command(&self, ctx: &NodeContext, command: &EntityCommand, attempt: u32) {
        let _ = self
            .inbox
            .fail(
                ctx,
                &command.command_id,
                ErrorEvent {
                    code: ErrorCode::DeadlineExpired,
                    phase: ErrorPhase::NodeRun,
                    message: "entity command expired".into(),
                    attempt: attempt as i32,
                    behavior: None,
                    next_attempt_at: None,
                    details: Default::default(),
                },
                RetryDecision::Fail,
            )
            .await;
    }

    async fn cancel_command(
        &self,
        ctx: &NodeContext,
        command: &EntityCommand,
        fencing_token: &FencingToken,
        reason: &str,
    ) {
        let cancelled = self.inbox.cancel(ctx, &command.command_id, reason).await;
        if !matches!(cancelled, Ok(true)) {
            let _ = self
                .store
                .release(ctx, &command.entity, fencing_token)
                .await;
        }
    }

    pub fn command_runner(&self) -> EntityCommandRunner {
        EntityCommandRunner {
            invoker: self.clone(),
        }
    }

    fn from_receipt(receipt: CommandReceipt) -> EntityInvocationResult {
        let (status, revision) = match &receipt.status {
            CommandStatus::Succeeded { revision, .. } => {
                (EntityInvocationStatus::Deduplicated, *revision)
            }
            CommandStatus::Failed { .. } | CommandStatus::Cancelled { .. } => {
                (EntityInvocationStatus::Deduplicated, 0)
            }
            CommandStatus::Pending | CommandStatus::Running { .. } => {
                (EntityInvocationStatus::Queued, 0)
            }
        };
        EntityInvocationResult {
            status,
            revision,
            output: receipt.result.or_else(|| receipt.status.result().cloned()),
            command_id: Some(receipt.command_id),
        }
    }
}

type EntityCompletion = CommandCompletion;

fn retry_for_attempt(attempt: u32) -> RetryDecision {
    if attempt < ENTITY_MAX_ATTEMPTS {
        RetryDecision::retry()
    } else {
        RetryDecision::Fail
    }
}

fn entity_error_event(error: &CoreError, attempt: u32) -> ErrorEvent {
    let code = match error {
        CoreError::InvalidFencing => ErrorCode::FencingTokenStale,
        CoreError::EntityConflict => ErrorCode::EntityConflict,
        CoreError::EntityLocked { .. } => ErrorCode::EntityLocked,
        CoreError::AdapterNotConfigured { .. } => ErrorCode::AdapterNotConfigured,
        CoreError::OperatorUnavailable { .. } => ErrorCode::OperatorUnavailable,
        CoreError::CapabilityUnavailable { .. } => ErrorCode::CapabilityUnavailable,
        CoreError::ProfileProviderUnavailable { .. } => ErrorCode::AdapterFailed,
        CoreError::Store { .. } => ErrorCode::StoreFailed,
        CoreError::Queue { .. } => ErrorCode::QueueFailed,
        _ => ErrorCode::NodeFailed,
    };
    ErrorEvent {
        code,
        phase: ErrorPhase::NodeRun,
        message: error.to_string(),
        attempt: attempt as i32,
        behavior: None,
        next_attempt_at: None,
        details: Default::default(),
    }
}

pub struct EntityCommandRunner {
    invoker: EntityInvoker,
}

impl EntityCommandRunner {
    pub async fn run_next(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
        worker_id: &str,
    ) -> Result<Option<EntityInvocationResult>, CoreError> {
        let holder = LockHolder::StateMutation {
            mutation_id: format!("entity-worker:{worker_id}"),
        };
        let Some(lock) = self
            .invoker
            .store
            .acquire(
                ctx,
                EntityLockRequest {
                    entity: entity.clone(),
                    holder: holder.clone(),
                    now: ctx.authority_now(),
                    lease: ENTITY_LOCK_LEASE,
                    fencing_token: None,
                },
            )
            .await?
        else {
            return Ok(None);
        };
        let leased = match self
            .invoker
            .inbox
            .next(ctx, entity, &holder.describe(), ENTITY_LOCK_LEASE)
            .await
        {
            Ok(leased) => leased,
            Err(error) => {
                let _ = self
                    .invoker
                    .store
                    .release(ctx, entity, &lock.fencing_token)
                    .await;
                return Err(error);
            }
        };
        let Some(leased) = leased else {
            self.invoker
                .store
                .release(ctx, entity, &lock.fencing_token)
                .await?;
            return Ok(None);
        };
        Ok(Some(
            self.invoker.execute_leased(ctx, leased, holder).await?,
        ))
    }

    pub async fn drain(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
        worker_id: &str,
        limit: usize,
    ) -> Result<Vec<EntityInvocationResult>, CoreError> {
        let mut results = Vec::new();
        for _ in 0..limit {
            let Some(result) = self.run_next(ctx, entity, worker_id).await? else {
                break;
            };
            results.push(result);
        }
        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::entity::{
        CommandCompletion, CommandStatus, EntityCommand, EntityLockRenewal, EntityState,
    };
    use crate::domain::context::ExecutionContext;
    use crate::domain::state::{ErrorEvent, StateCommit, StateScope};

    use crate::contracts::entity::{
        CommandReceipt, EntityCommit, EntityInboxPort, EntityLock, EntityLockRequest,
        EntityMutation, InboxStats, LeasedCommand, RetryDecision,
    };
    use crate::contracts::ports::{
        EntityHandlerPort, EntityInvocationRequest,
        EntityInvocationResult as ContractInvocationResult, EntityStorePort,
    };
    use crate::domain::context::EntityKey;
    use crate::domain::state::FencingToken;
    use crate::domain::utils::JsonMap;
    use crate::entity::invoke::{
        Arc, CoreError, Duration, ENTITY_LOCK_LEASE, EntityAccess, EntityInvocationStatus,
        EntityInvoker, EntityRef, ExecutionRef, InvocationTarget, LockHolder, NodeContext, Value,
    };
    use crate::local::volatile::VolatileClock;
    use async_trait::async_trait;
    use chrono::Utc;
    use serde_json::json;
    use std::sync::Mutex;

    struct Store {
        lock: Option<EntityLock>,
        state: Option<(JsonMap, i64)>,
        released: Mutex<bool>,
        committed: Mutex<bool>,
        acquired_at: Mutex<Option<chrono::DateTime<Utc>>>,
    }

    #[async_trait]
    impl EntityStorePort for Store {
        async fn load(
            &self,
            _ctx: &NodeContext,
            _entity: &EntityRef,
        ) -> Result<Option<EntityState>, CoreError> {
            Ok(None)
        }

        async fn acquire(
            &self,
            _ctx: &NodeContext,
            request: EntityLockRequest,
        ) -> Result<Option<EntityLock>, CoreError> {
            *self.acquired_at.lock().unwrap() = Some(request.now);
            Ok(self.lock.clone())
        }

        async fn renew(
            &self,
            _ctx: &NodeContext,
            _request: EntityLockRenewal,
        ) -> Result<Option<EntityLock>, CoreError> {
            Ok(self.lock.clone())
        }

        async fn release(
            &self,
            _ctx: &NodeContext,
            _entity: &EntityRef,
            _token: &FencingToken,
        ) -> Result<(), CoreError> {
            *self.released.lock().unwrap() = true;
            Ok(())
        }

        async fn commit(
            &self,
            _ctx: &NodeContext,
            mutation: EntityMutation,
        ) -> Result<EntityCommit, CoreError> {
            *self.committed.lock().unwrap() = true;
            Ok(EntityCommit {
                revision: mutation.expected_revision + 1,
                state: mutation.state,
            })
        }

        async fn read(
            &self,
            _ctx: &NodeContext,
            _entity: &EntityRef,
        ) -> Result<Option<(JsonMap, i64)>, CoreError> {
            Ok(self.state.clone())
        }
    }

    struct Inbox {
        receipt: CommandReceipt,
        completed: Mutex<bool>,
    }

    #[async_trait]
    impl EntityInboxPort for Inbox {
        async fn enqueue(
            &self,
            _ctx: &NodeContext,
            _command: EntityCommand,
        ) -> Result<CommandReceipt, CoreError> {
            Ok(self.receipt.clone())
        }

        async fn next(
            &self,
            _ctx: &NodeContext,
            _entity: &EntityRef,
            _holder: &str,
            _lease: Duration,
        ) -> Result<Option<LeasedCommand>, CoreError> {
            Ok(None)
        }

        async fn claim(
            &self,
            _ctx: &NodeContext,
            entity: &EntityRef,
            command_id: &str,
            _holder: &str,
            lease: Duration,
        ) -> Result<Option<LeasedCommand>, CoreError> {
            let expires_at = Utc::now() + chrono::Duration::from_std(lease).unwrap();
            let context = ExecutionContext {
                execution: execution(),
                invocation_id: command_id.into(),
                ..ExecutionContext::default()
            };
            let command = EntityCommand::new(entity.clone(), "increment", Value::Null)
                .with_command_id(command_id)
                .with_context(context);
            Ok(Some(LeasedCommand {
                command,
                fencing_token: FencingToken::INITIAL.next(),
                lease_expires_at: expires_at,
                attempt: 1,
            }))
        }

        async fn complete(
            &self,
            _ctx: &NodeContext,
            completion: CommandCompletion,
        ) -> Result<StateCommit, CoreError> {
            *self.completed.lock().unwrap() = true;
            Ok(StateCommit {
                scope: StateScope::Entity(completion.mutation.entity),
                revision: completion.mutation.expected_revision + 1,
                entries: Default::default(),
            })
        }

        async fn fail(
            &self,
            _ctx: &NodeContext,
            _command_id: &str,
            _error: ErrorEvent,
            _retry: RetryDecision,
        ) -> Result<(), CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn cancel(
            &self,
            _ctx: &NodeContext,
            _command_id: &str,
            _reason: &str,
        ) -> Result<bool, CoreError> {
            Ok(false)
        }

        async fn stats(
            &self,
            _ctx: &NodeContext,
            _entity: &EntityRef,
        ) -> Result<InboxStats, CoreError> {
            Ok(InboxStats::default())
        }
    }

    struct Handler {
        panic: bool,
    }

    #[async_trait]
    impl EntityHandlerPort for Handler {
        async fn invoke(
            &self,
            _ctx: &NodeContext,
            request: EntityInvocationRequest,
        ) -> Result<ContractInvocationResult, CoreError> {
            if self.panic {
                panic!("handler panic")
            }
            Ok(ContractInvocationResult {
                state: request.state,
                output: Some(json!({"handler": request.handler})),
            })
        }
    }

    struct MutatingQueryHandler;

    #[async_trait]
    impl EntityHandlerPort for MutatingQueryHandler {
        async fn invoke(
            &self,
            _ctx: &NodeContext,
            mut request: EntityInvocationRequest,
        ) -> Result<ContractInvocationResult, CoreError> {
            request.state.insert("mutated".into(), json!(true));
            Ok(ContractInvocationResult {
                state: request.state,
                output: None,
            })
        }
    }

    fn entity_target(access: EntityAccess) -> InvocationTarget {
        InvocationTarget::Entity {
            organization_id: "org".into(),
            project_id: "project".into(),
            environment: "prod".into(),
            service: "counter".into(),
            key: EntityKey::new("key").unwrap(),
            handler: "increment".into(),
            access,
            scope: None,
        }
    }

    fn execution() -> ExecutionRef {
        ExecutionRef::new("entity-test", "run-0").unwrap()
    }

    fn lock() -> EntityLock {
        let execution = execution();
        EntityLock {
            holder: LockHolder::Invocation {
                execution,
                invocation_id: "invocation-1".into(),
            },
            fencing_token: FencingToken::INITIAL.next(),
            generation: 1,
            acquired_at: Utc::now(),
            expires_at: Utc::now() + ENTITY_LOCK_LEASE,
        }
    }

    fn invoker(store: Store, inbox: Inbox, handler: Handler) -> EntityInvoker {
        EntityInvoker {
            store: Arc::new(store),
            inbox: Arc::new(inbox),
            handler: Arc::new(handler),
        }
    }

    fn receipt() -> CommandReceipt {
        CommandReceipt {
            command_id: "command-1".into(),
            seq: 1,
            duplicate: false,
            status: CommandStatus::Pending,
            result: Some(json!({"queued": true})),
        }
    }

    #[tokio::test]
    async fn shared_invocation_reads_and_handles_without_a_lock() {
        // Arrange
        let invoker = invoker(
            Store {
                lock: None,
                state: Some((JsonMap::from_iter([(String::from("count"), json!(2))]), 4)),
                released: Mutex::new(false),
                committed: Mutex::new(false),
                acquired_at: Mutex::new(None),
            },
            Inbox {
                receipt: receipt(),
                completed: Mutex::new(false),
            },
            Handler { panic: false },
        );

        // Act
        let result = invoker
            .invoke(
                &NodeContext::default(),
                &entity_target(EntityAccess::Shared),
                json!({"delta": 1}),
                execution(),
                "invocation-1".into(),
            )
            .await
            .unwrap();

        // Assert
        assert!(matches!(result.status, EntityInvocationStatus::Created));
        assert_eq!(result.revision, 4);
        assert_eq!(result.output, Some(json!({"handler": "increment"})));
    }

    #[tokio::test]
    async fn shared_invocation_rejects_state_mutation() {
        let invoker = EntityInvoker {
            store: Arc::new(Store {
                lock: None,
                state: Some((JsonMap::from_iter([(String::from("count"), json!(2))]), 4)),
                released: Mutex::new(false),
                committed: Mutex::new(false),
                acquired_at: Mutex::new(None),
            }),
            inbox: Arc::new(Inbox {
                receipt: receipt(),
                completed: Mutex::new(false),
            }),
            handler: Arc::new(MutatingQueryHandler),
        };

        let result = invoker
            .invoke(
                &NodeContext::default(),
                &entity_target(EntityAccess::Shared),
                Value::Null,
                execution(),
                "invocation-1".into(),
            )
            .await;

        assert!(
            matches!(result, Err(CoreError::InvalidCommand { reason: message }) if message.contains("cannot mutate"))
        );
    }

    #[tokio::test]
    async fn exclusive_invocation_commits_and_releases_its_lock() {
        // Arrange
        let store = Arc::new(Store {
            lock: Some(lock()),
            state: Some((JsonMap::new(), 7)),
            released: Mutex::new(false),
            committed: Mutex::new(false),
            acquired_at: Mutex::new(None),
        });
        let invoker = EntityInvoker {
            store: store.clone(),
            inbox: Arc::new(Inbox {
                receipt: receipt(),
                completed: Mutex::new(false),
            }),
            handler: Arc::new(Handler { panic: false }),
        };

        // Act
        let result = invoker
            .invoke(
                &NodeContext::default(),
                &entity_target(EntityAccess::Exclusive),
                json!({"delta": 1}),
                execution(),
                "invocation-1".into(),
            )
            .await
            .unwrap();

        // Assert
        assert!(matches!(result.status, EntityInvocationStatus::Created));
        assert_eq!(result.revision, 8);
        assert!(!*store.committed.lock().unwrap());
    }

    #[tokio::test]
    async fn a_busy_exclusive_entity_is_queued_with_the_invocation_id() {
        // Arrange
        let invoker = invoker(
            Store {
                lock: None,
                state: Some((JsonMap::new(), 3)),
                released: Mutex::new(false),
                committed: Mutex::new(false),
                acquired_at: Mutex::new(None),
            },
            Inbox {
                receipt: receipt(),
                completed: Mutex::new(false),
            },
            Handler { panic: false },
        );

        // Act
        let result = invoker
            .invoke(
                &NodeContext::default(),
                &entity_target(EntityAccess::Exclusive),
                json!(null),
                execution(),
                "invocation-1".into(),
            )
            .await
            .unwrap();

        // Assert
        assert!(matches!(result.status, EntityInvocationStatus::Queued));
        assert_eq!(result.revision, 3);
        assert_eq!(result.command_id.as_deref(), Some("command-1"));
        assert_eq!(result.output, Some(json!({"queued": true})));
    }

    #[tokio::test]
    async fn exclusive_lock_acquire_uses_live_authority_time() {
        // Arrange
        let authority_now = chrono::DateTime::<Utc>::from_timestamp(2_000, 0).expect("timestamp");
        let store = Arc::new(Store {
            lock: Some(lock()),
            state: Some((JsonMap::new(), 7)),
            released: Mutex::new(false),
            committed: Mutex::new(false),
            acquired_at: Mutex::new(None),
        });
        let invoker = EntityInvoker {
            store: store.clone(),
            inbox: Arc::new(Inbox {
                receipt: receipt(),
                completed: Mutex::new(false),
            }),
            handler: Arc::new(Handler { panic: false }),
        };
        let mut context = NodeContext::new();
        context.clock = Arc::new(VolatileClock::at(authority_now));

        // Act
        let result = invoker
            .invoke(
                &context,
                &entity_target(EntityAccess::Exclusive),
                json!({"delta": 1}),
                execution(),
                "invocation-1".into(),
            )
            .await;

        // Assert
        assert!(result.is_ok());
        assert_eq!(*store.acquired_at.lock().unwrap(), Some(authority_now));
    }

    #[tokio::test]
    async fn non_entity_targets_and_panics_are_reported_without_leaking_a_panic() {
        // Arrange
        let invoker = invoker(
            Store {
                lock: Some(lock()),
                state: None,
                released: Mutex::new(false),
                committed: Mutex::new(false),
                acquired_at: Mutex::new(None),
            },
            Inbox {
                receipt: receipt(),
                completed: Mutex::new(false),
            },
            Handler { panic: true },
        );

        // Act
        let target_error = invoker
            .invoke(
                &NodeContext::default(),
                &InvocationTarget::default(),
                Value::Null,
                execution(),
                "invocation-1".into(),
            )
            .await;
        let panic_error = invoker
            .invoke(
                &NodeContext::default(),
                &entity_target(EntityAccess::Exclusive),
                Value::Null,
                execution(),
                "invocation-1".into(),
            )
            .await;

        // Assert
        assert!(matches!(
            target_error,
            Err(CoreError::InvalidCommand { .. })
        ));
        assert!(matches!(panic_error, Err(CoreError::Message { .. })));
    }
}
