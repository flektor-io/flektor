// Test-only reference copied from c76ccb205c49fdd56b41ddc8d603dbca69f18f1b.
use crate::contracts::entity::{
    CommandCompletion, CommandReceipt, CommandStatus, DEFAULT_MAX_INBOX_ENTRIES,
    ENTITY_SCHEMA_VERSION, EntityCommand, EntityCommandCompleted, EntityCommandOutboxPort,
    EntityCommandOutboxRecord, EntityCommit, EntityInboxPort, EntityLock, EntityLockRenewal,
    EntityLockRequest, EntityMutation, EntityOutboxDeliveryToken, EntityOutboxLease, EntityState,
    InboxStats, LeasedCommand, LeasedEntityCommandEvent, RetryDecision,
};
use crate::contracts::ports::EntityStorePort;
use crate::domain::context::{EntityRef, NodeContext};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
use crate::domain::state::{ErrorEvent, FencingToken, StateCommit, StateScope};
use crate::domain::utils::JsonMap;
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Default)]
struct EntityStateMap {
    states: Arc<Mutex<BTreeMap<EntityRef, EntityState>>>,
}

impl EntityStateMap {
    fn state(&self, entity: &EntityRef, now: DateTime<Utc>) -> EntityState {
        EntityState {
            schema_version: ENTITY_SCHEMA_VERSION,
            entity: entity.clone(),
            state: JsonMap::new(),
            kv: BTreeMap::new(),
            kv_revisions: BTreeMap::new(),
            inbox: BTreeMap::new(),
            command_attempts: BTreeMap::new(),
            next_command_seq: 0,
            command_outbox: BTreeMap::new(),
            revision: 0,
            created_at: now,
            updated_at: now,
            lock: None,
        }
    }

    fn lease_until(now: DateTime<Utc>, lease: Duration) -> DateTime<Utc> {
        now + ChronoDuration::from_std(lease).unwrap_or_else(|_| ChronoDuration::zero())
    }

    fn lock_matches(lock: &EntityLock, holder: &str, token: Option<&FencingToken>) -> bool {
        lock.holder.describe() == holder && token.is_none_or(|token| token == &lock.fencing_token)
    }

    fn receipt(command: &EntityCommand, duplicate: bool) -> CommandReceipt {
        CommandReceipt {
            command_id: command.command_id.clone(),
            seq: command.seq,
            duplicate,
            result: command.status.result().cloned(),
            status: command.status.clone(),
        }
    }

    fn state_commit(entity: &EntityRef, revision: i64) -> StateCommit {
        StateCommit {
            scope: StateScope::Entity(entity.clone()),
            revision,
            entries: BTreeMap::new(),
        }
    }

    fn expire_command(command: &mut EntityCommand, attempt: u32, now: DateTime<Utc>) {
        command.status = CommandStatus::Failed {
            error: ErrorEvent {
                code: ErrorCode::DeadlineExpired,
                phase: ErrorPhase::NodeRun,
                message: "entity command expired".into(),
                attempt: attempt as i32,
                behavior: None,
                next_attempt_at: None,
                details: Default::default(),
            },
            completed_at: now,
        };
    }
}

pub struct InMemoryEntityStore {
    data: EntityStateMap,
}

impl InMemoryEntityStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            data: EntityStateMap::default(),
        })
    }

    fn data(&self) -> EntityStateMap {
        self.data.clone()
    }
}

#[async_trait]
impl EntityStorePort for InMemoryEntityStore {
    async fn load(
        &self,
        _ctx: &NodeContext,
        entity: &EntityRef,
    ) -> Result<Option<EntityState>, CoreError> {
        Ok(self
            .data
            .states
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "entity state lock is poisoned".into(),
            })?
            .get(entity)
            .cloned())
    }

    async fn acquire(
        &self,
        _ctx: &NodeContext,
        request: EntityLockRequest,
    ) -> Result<Option<EntityLock>, CoreError> {
        request.entity.validate()?;
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let state = states
            .entry(request.entity.clone())
            .or_insert_with(|| self.data.state(&request.entity, request.now));

        if let Some(lock) = &mut state.lock {
            if lock.is_live(request.now) {
                if EntityStateMap::lock_matches(
                    lock,
                    &request.holder.describe(),
                    request.fencing_token.as_ref(),
                ) {
                    lock.expires_at = EntityStateMap::lease_until(request.now, request.lease);
                    return Ok(Some(lock.clone()));
                }
                return Ok(None);
            }
            if let Some(token) = &request.fencing_token
                && token != &lock.fencing_token
            {
                return Err(CoreError::InvalidFencing);
            }
        }

        let previous = state
            .lock
            .as_ref()
            .map(|lock| lock.fencing_token.clone())
            .unwrap_or(FencingToken::INITIAL);
        let generation = state
            .lock
            .as_ref()
            .map(|lock| lock.generation.saturating_add(1))
            .unwrap_or(1);
        let lock = EntityLock {
            holder: request.holder,
            fencing_token: previous.next(),
            generation,
            acquired_at: request.now,
            expires_at: EntityStateMap::lease_until(request.now, request.lease),
        };
        state.lock = Some(lock.clone());
        state.updated_at = request.now;
        Ok(Some(lock))
    }

    async fn renew(
        &self,
        _ctx: &NodeContext,
        request: EntityLockRenewal,
    ) -> Result<Option<EntityLock>, CoreError> {
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let Some(state) = states.get_mut(&request.entity) else {
            return Ok(None);
        };
        let Some(lock) = &mut state.lock else {
            return Ok(None);
        };
        if !lock.is_live(request.now)
            || lock.holder != request.holder
            || lock.fencing_token != request.fencing_token
        {
            return Ok(None);
        }
        lock.expires_at = EntityStateMap::lease_until(request.now, request.lease);
        Ok(Some(lock.clone()))
    }

    async fn release(
        &self,
        _ctx: &NodeContext,
        entity: &EntityRef,
        token: &FencingToken,
    ) -> Result<(), CoreError> {
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let Some(state) = states.get_mut(entity) else {
            return Ok(());
        };
        match &state.lock {
            Some(lock) if &lock.fencing_token == token => {
                state.lock = None;
                Ok(())
            }
            Some(_) => Err(CoreError::InvalidFencing),
            None => Ok(()),
        }
    }

    async fn commit(
        &self,
        ctx: &NodeContext,
        mutation: EntityMutation,
    ) -> Result<EntityCommit, CoreError> {
        let now = ctx.authority_now();
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let state = states
            .entry(mutation.entity.clone())
            .or_insert_with(|| self.data.state(&mutation.entity, now));
        let Some(lock) = &state.lock else {
            return Err(CoreError::InvalidFencing);
        };
        if !lock.is_live(now) || lock.fencing_token != mutation.fencing_token {
            return Err(CoreError::InvalidFencing);
        }
        if state.revision != mutation.expected_revision {
            return Err(CoreError::EntityConflict);
        }
        state.state = mutation.state.clone();
        state.revision = state.revision.saturating_add(1);
        state.updated_at = now;
        Ok(EntityCommit {
            revision: state.revision,
            state: state.state.clone(),
        })
    }

    async fn read(
        &self,
        _ctx: &NodeContext,
        entity: &EntityRef,
    ) -> Result<Option<(JsonMap, i64)>, CoreError> {
        Ok(self
            .data
            .states
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "entity state lock is poisoned".into(),
            })?
            .get(entity)
            .map(|state| (state.state.clone(), state.revision)))
    }
}

pub struct InMemoryEntityInbox {
    data: EntityStateMap,
}

impl InMemoryEntityInbox {
    pub fn new(store: &Arc<InMemoryEntityStore>) -> Arc<Self> {
        Arc::new(Self { data: store.data() })
    }

    fn claim_inner(
        &self,
        entity: &EntityRef,
        command_id: Option<&str>,
        holder: &str,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<LeasedCommand>, CoreError> {
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let Some(state) = states.get_mut(entity) else {
            return Ok(None);
        };
        let Some(lock) = &state.lock else {
            return Ok(None);
        };
        if !lock.is_live(now) || lock.holder.describe() != holder {
            return Ok(None);
        }
        let attempts = &state.command_attempts;
        for command in state.inbox.values_mut() {
            let attempt = attempts
                .get(&command.command_id)
                .copied()
                .unwrap_or_default();
            if command
                .expires_at
                .is_some_and(|expires_at| expires_at <= now)
                && !command.status.is_terminal()
            {
                EntityStateMap::expire_command(command, attempt, now);
            } else if matches!(
                command.status,
                CommandStatus::Running {
                    lease_expires_at,
                    ..
                } if lease_expires_at <= now
            ) {
                command.status = CommandStatus::Pending;
            }
        }
        let selected = state
            .inbox
            .values()
            .filter(|command| matches!(command.status, CommandStatus::Pending))
            .filter(|command| command.run_at.is_none_or(|run_at| run_at <= now))
            .filter(|command| command_id.is_none_or(|wanted| wanted == command.command_id))
            .min_by_key(|command| command.seq)
            .map(|command| command.command_id.clone());
        let Some(selected) = selected else {
            return Ok(None);
        };
        let attempt = state
            .command_attempts
            .entry(selected.clone())
            .and_modify(|attempt| *attempt = attempt.saturating_add(1))
            .or_insert(1);
        let expires_at = EntityStateMap::lease_until(now, lease);
        let command = state
            .inbox
            .get_mut(&selected)
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: selected.clone(),
            })?;
        command.status = CommandStatus::Running {
            holder: holder.to_owned(),
            lease_expires_at: expires_at,
        };
        Ok(Some(LeasedCommand {
            command: command.clone(),
            fencing_token: lock.fencing_token.clone(),
            lease_expires_at: expires_at,
            attempt: *attempt,
        }))
    }
}

#[async_trait]
impl EntityInboxPort for InMemoryEntityInbox {
    async fn enqueue(
        &self,
        ctx: &NodeContext,
        mut command: EntityCommand,
    ) -> Result<CommandReceipt, CoreError> {
        command.validate()?;
        let now = ctx.authority_now();
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let state = states
            .entry(command.entity.clone())
            .or_insert_with(|| self.data.state(&command.entity, now));
        if let Some(existing) = state.inbox.get(&command.command_id) {
            return Ok(EntityStateMap::receipt(existing, true));
        }
        let non_terminal = state
            .inbox
            .values()
            .filter(|item| !item.status.is_terminal())
            .count();
        if non_terminal >= DEFAULT_MAX_INBOX_ENTRIES {
            return Err(CoreError::InboxFull {
                max: DEFAULT_MAX_INBOX_ENTRIES,
            });
        }
        state.next_command_seq = state.next_command_seq.saturating_add(1);
        command.seq = state.next_command_seq;
        state
            .inbox
            .insert(command.command_id.clone(), command.clone());
        Ok(EntityStateMap::receipt(&command, false))
    }

    async fn lookup(
        &self,
        _ctx: &NodeContext,
        entity: &EntityRef,
        command_id: &str,
    ) -> Result<Option<CommandReceipt>, CoreError> {
        Ok(self
            .data
            .states
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "entity state lock is poisoned".into(),
            })?
            .get(entity)
            .and_then(|state| state.inbox.get(command_id))
            .map(|command| EntityStateMap::receipt(command, true)))
    }

    async fn claim(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
        command_id: &str,
        holder: &str,
        lease: Duration,
    ) -> Result<Option<LeasedCommand>, CoreError> {
        self.claim_inner(entity, Some(command_id), holder, lease, ctx.authority_now())
    }

    async fn next(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
        holder: &str,
        lease: Duration,
    ) -> Result<Option<LeasedCommand>, CoreError> {
        self.claim_inner(entity, None, holder, lease, ctx.authority_now())
    }

    async fn complete(
        &self,
        ctx: &NodeContext,
        completion: CommandCompletion,
    ) -> Result<StateCommit, CoreError> {
        let now = ctx.authority_now();
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let state = states.get_mut(&completion.mutation.entity).ok_or_else(|| {
            CoreError::CommandNotFound {
                identifier: completion.command_id.clone(),
            }
        })?;
        let lock = state.lock.as_ref().ok_or(CoreError::InvalidFencing)?;
        if lock.fencing_token != completion.fencing_token || !lock.is_live(now) {
            return Err(CoreError::InvalidFencing);
        }
        if state.revision != completion.mutation.expected_revision {
            return Err(CoreError::EntityConflict);
        }
        let command_expired = state
            .inbox
            .get(&completion.command_id)
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: completion.command_id.clone(),
            })?
            .expires_at
            .is_some_and(|expires_at| expires_at <= now);
        if command_expired {
            let attempt = state
                .command_attempts
                .get(&completion.command_id)
                .copied()
                .unwrap_or_default();
            let command = state.inbox.get_mut(&completion.command_id).ok_or_else(|| {
                CoreError::CommandNotFound {
                    identifier: completion.command_id.clone(),
                }
            })?;
            if !command.status.is_terminal() {
                EntityStateMap::expire_command(command, attempt, now);
            }
            if completion.release_lock {
                state.lock = None;
            }
            return Err(CoreError::InvalidCommand {
                reason: "entity command expired".into(),
            });
        }
        let command = state.inbox.get_mut(&completion.command_id).ok_or_else(|| {
            CoreError::CommandNotFound {
                identifier: completion.command_id.clone(),
            }
        })?;
        if command.status.is_terminal() {
            return Err(CoreError::CommandAlreadyTerminal {
                identifier: completion.command_id,
            });
        }
        state.state = completion.mutation.state.clone();
        state.revision = state.revision.saturating_add(1);
        state.updated_at = now;
        command.status = CommandStatus::Succeeded {
            result: completion.result.clone(),
            revision: state.revision,
            completed_at: now,
        };
        state.command_outbox.insert(
            EntityCommand::completion_event_id(command),
            EntityCommandOutboxRecord::new(EntityCommandCompleted::new(
                command,
                state.revision,
                completion.result,
                now,
            )),
        );
        if completion.release_lock {
            state.lock = None;
        }
        Ok(EntityStateMap::state_commit(&state.entity, state.revision))
    }

    async fn fail(
        &self,
        ctx: &NodeContext,
        command_id: &str,
        error: ErrorEvent,
        retry: RetryDecision,
    ) -> Result<(), CoreError> {
        let now = ctx.authority_now();
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let (_, state) = states
            .iter_mut()
            .find(|(_, state)| state.inbox.contains_key(command_id))
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: command_id.into(),
            })?;
        let command =
            state
                .inbox
                .get_mut(command_id)
                .ok_or_else(|| CoreError::CommandNotFound {
                    identifier: command_id.into(),
                })?;
        if command.status.is_terminal() {
            return Err(CoreError::CommandAlreadyTerminal {
                identifier: command_id.into(),
            });
        }
        match retry {
            RetryDecision::Retry { run_at } => {
                command.status = CommandStatus::Pending;
                command.run_at = run_at;
            }
            RetryDecision::Pause { reason } => {
                command.status = CommandStatus::Failed {
                    error: ErrorEvent {
                        message: format!("{reason}: {}", error.message),
                        ..error
                    },
                    completed_at: now,
                };
            }
            RetryDecision::Fail => {
                command.status = CommandStatus::Failed {
                    error,
                    completed_at: now,
                };
            }
        }
        state.lock = None;
        Ok(())
    }

    async fn cancel(
        &self,
        ctx: &NodeContext,
        command_id: &str,
        reason: &str,
    ) -> Result<bool, CoreError> {
        let now = ctx.authority_now();
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let (_, state) = states
            .iter_mut()
            .find(|(_, state)| state.inbox.contains_key(command_id))
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: command_id.into(),
            })?;
        let command =
            state
                .inbox
                .get_mut(command_id)
                .ok_or_else(|| CoreError::CommandNotFound {
                    identifier: command_id.into(),
                })?;
        if command.status.is_terminal() {
            return Ok(false);
        }
        command.status = CommandStatus::Cancelled {
            reason: reason.into(),
            completed_at: now,
        };
        state.lock = None;
        Ok(true)
    }

    async fn stats(&self, _ctx: &NodeContext, entity: &EntityRef) -> Result<InboxStats, CoreError> {
        let states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let Some(state) = states.get(entity) else {
            return Ok(InboxStats {
                capacity: DEFAULT_MAX_INBOX_ENTRIES,
                ..InboxStats::default()
            });
        };
        let pending = state
            .inbox
            .values()
            .filter(|command| matches!(command.status, CommandStatus::Pending))
            .count();
        let running = state
            .inbox
            .values()
            .filter(|command| matches!(command.status, CommandStatus::Running { .. }))
            .count();
        let terminal = state.inbox.len().saturating_sub(pending + running);
        Ok(InboxStats {
            pending,
            running,
            terminal,
            total: state.inbox.len(),
            capacity: DEFAULT_MAX_INBOX_ENTRIES,
            next_seq: state.next_command_seq,
            outbox_pending: state.command_outbox.len(),
        })
    }
}

#[async_trait]
impl EntityCommandOutboxPort for InMemoryEntityInbox {
    async fn lease_outbox(
        &self,
        ctx: &NodeContext,
        consumer_id: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<LeasedEntityCommandEvent>, CoreError> {
        let now = ctx.authority_now();
        let expires_at = EntityStateMap::lease_until(now, lease);
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let mut leased = Vec::new();
        for state in states.values_mut() {
            for record in state.command_outbox.values_mut() {
                let available = record
                    .lease
                    .as_ref()
                    .is_none_or(|current| current.lease_expires_at <= now);
                if !available || leased.len() >= limit {
                    continue;
                }
                record.next_delivery_token = record.next_delivery_token.saturating_add(1);
                let token = EntityOutboxDeliveryToken(record.next_delivery_token);
                record.lease = Some(EntityOutboxLease {
                    consumer_id: consumer_id.into(),
                    delivery_token: token.clone(),
                    lease_expires_at: expires_at,
                });
                leased.push(LeasedEntityCommandEvent {
                    event: record.event.clone(),
                    delivery_token: token,
                    lease_expires_at: expires_at,
                });
            }
        }
        Ok(leased)
    }

    async fn ack_outbox(
        &self,
        _ctx: &NodeContext,
        event_id: &str,
        delivery_token: EntityOutboxDeliveryToken,
    ) -> Result<(), CoreError> {
        let mut states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        for state in states.values_mut() {
            let Some(record) = state.command_outbox.get(event_id) else {
                continue;
            };
            if record.lease.as_ref().map(|lease| &lease.delivery_token) != Some(&delivery_token) {
                return Err(CoreError::InvalidFencing);
            }
            state.command_outbox.remove(event_id);
            return Ok(());
        }
        Err(CoreError::CommandNotFound {
            identifier: event_id.into(),
        })
    }
}

impl Default for InMemoryEntityInbox {
    fn default() -> Self {
        let store = InMemoryEntityStore::new();
        Self { data: store.data() }
    }
}
