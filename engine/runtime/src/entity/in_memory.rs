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
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Default)]
struct EntityStateMap {
    states: Arc<Mutex<BTreeMap<EntityRef, Slot>>>,
    outbox_index: Arc<Mutex<BTreeMap<String, EntityRef>>>,
    outbox_entities: Arc<Mutex<BTreeSet<EntityRef>>>,
}

struct Slot {
    state: EntityState,
    active: BTreeSet<String>,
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

    fn slot(&self, entity: &EntityRef, now: DateTime<Utc>) -> Slot {
        Slot {
            state: self.state(entity, now),
            active: BTreeSet::new(),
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

    fn set_status(slot: &mut Slot, command_id: &str, status: CommandStatus) {
        if status.is_terminal() {
            slot.active.remove(command_id);
        } else {
            slot.active.insert(command_id.into());
        }
        if let Some(command) = slot.state.inbox.get_mut(command_id) {
            command.status = status;
        }
    }

    fn expire_command(slot: &mut Slot, command_id: &str, attempt: u32, now: DateTime<Utc>) {
        Self::set_status(
            slot,
            command_id,
            CommandStatus::Failed {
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
            },
        );
    }
}

#[cfg(test)]
#[path = "in_memory_reference.rs"]
mod reference;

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
            .map(|slot| slot.state.clone()))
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
        let slot = states
            .entry(request.entity.clone())
            .or_insert_with(|| self.data.slot(&request.entity, request.now));
        let state = &mut slot.state;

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
        let Some(slot) = states.get_mut(&request.entity) else {
            return Ok(None);
        };
        let state = &mut slot.state;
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
        let Some(slot) = states.get_mut(entity) else {
            return Ok(());
        };
        let state = &mut slot.state;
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
        let slot = states
            .entry(mutation.entity.clone())
            .or_insert_with(|| self.data.slot(&mutation.entity, now));
        let state = &mut slot.state;
        let Some(lock) = &state.lock else {
            return Err(CoreError::InvalidFencing);
        };
        if !lock.is_live(now) || lock.fencing_token != mutation.fencing_token {
            return Err(CoreError::InvalidFencing);
        }
        if state.revision != mutation.expected_revision {
            return Err(CoreError::EntityConflict);
        }
        state.state.clone_from(&mutation.state);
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
            .map(|slot| (slot.state.state.clone(), slot.state.revision)))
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
        let Some(slot) = states.get_mut(entity) else {
            return Ok(None);
        };
        let state = &mut slot.state;
        let Some(lock) = &state.lock else {
            return Ok(None);
        };
        if !lock.is_live(now) || lock.holder.describe() != holder {
            return Ok(None);
        }
        let fencing_token = lock.fencing_token.clone();
        let expired = slot
            .active
            .iter()
            .filter_map(|command_id| {
                let command = slot.state.inbox.get(command_id)?;
                command
                    .expires_at
                    .is_some_and(|expires_at| expires_at <= now)
                    .then(|| {
                        (
                            command_id.clone(),
                            slot.state
                                .command_attempts
                                .get(command_id)
                                .copied()
                                .unwrap_or_default(),
                        )
                    })
            })
            .collect::<Vec<_>>();
        for (command_id, attempt) in expired {
            EntityStateMap::expire_command(slot, &command_id, attempt, now);
        }
        let expired_leases = slot
            .active
            .iter()
            .filter_map(|command_id| {
                let command = slot.state.inbox.get(command_id)?;
                matches!(
                    command.status,
                    CommandStatus::Running {
                        lease_expires_at,
                        ..
                    } if lease_expires_at <= now
                )
                .then(|| command_id.clone())
            })
            .collect::<Vec<_>>();
        for command_id in expired_leases {
            EntityStateMap::set_status(slot, &command_id, CommandStatus::Pending);
        }
        let selected = slot
            .active
            .iter()
            .filter_map(|command_id| slot.state.inbox.get(command_id))
            .filter(|command| matches!(command.status, CommandStatus::Pending))
            .filter(|command| command.run_at.is_none_or(|run_at| run_at <= now))
            .filter(|command| command_id.is_none_or(|wanted| wanted == command.command_id))
            .min_by_key(|command| command.seq)
            .map(|command| command.command_id.clone());
        let Some(selected) = selected else {
            return Ok(None);
        };
        let attempt = slot
            .state
            .command_attempts
            .entry(selected.clone())
            .and_modify(|attempt| *attempt = attempt.saturating_add(1))
            .or_insert(1);
        let attempt = *attempt;
        let expires_at = EntityStateMap::lease_until(now, lease);
        EntityStateMap::set_status(
            slot,
            &selected,
            CommandStatus::Running {
                holder: holder.to_owned(),
                lease_expires_at: expires_at,
            },
        );
        let command =
            slot.state
                .inbox
                .get_mut(&selected)
                .ok_or_else(|| CoreError::CommandNotFound {
                    identifier: selected.clone(),
                })?;
        Ok(Some(LeasedCommand {
            command: command.clone(),
            fencing_token,
            lease_expires_at: expires_at,
            attempt,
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
        let slot = states
            .entry(command.entity.clone())
            .or_insert_with(|| self.data.slot(&command.entity, now));
        if let Some(existing) = slot.state.inbox.get(&command.command_id) {
            return Ok(EntityStateMap::receipt(existing, true));
        }
        if slot.active.len() >= DEFAULT_MAX_INBOX_ENTRIES {
            return Err(CoreError::InboxFull {
                max: DEFAULT_MAX_INBOX_ENTRIES,
            });
        }
        slot.state.next_command_seq = slot.state.next_command_seq.saturating_add(1);
        command.seq = slot.state.next_command_seq;
        slot.state
            .inbox
            .insert(command.command_id.clone(), command.clone());
        EntityStateMap::set_status(slot, &command.command_id, command.status.clone());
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
            .and_then(|slot| slot.state.inbox.get(command_id))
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
        let mut outbox_index = self
            .data
            .outbox_index
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "entity outbox index lock is poisoned".into(),
            })?;
        let mut outbox_entities =
            self.data
                .outbox_entities
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "entity outbox entity lock is poisoned".into(),
                })?;
        let slot = states.get_mut(&completion.mutation.entity).ok_or_else(|| {
            CoreError::CommandNotFound {
                identifier: completion.command_id.clone(),
            }
        })?;
        let state = &mut slot.state;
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
            let command_is_terminal = state
                .inbox
                .get(&completion.command_id)
                .ok_or_else(|| CoreError::CommandNotFound {
                    identifier: completion.command_id.clone(),
                })?
                .status
                .is_terminal();
            if !command_is_terminal {
                EntityStateMap::expire_command(slot, &completion.command_id, attempt, now);
            }
            if completion.release_lock {
                slot.state.lock = None;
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
        state.state.clone_from(&completion.mutation.state);
        state.revision = state.revision.saturating_add(1);
        state.updated_at = now;
        let revision = state.revision;
        EntityStateMap::set_status(
            slot,
            &completion.command_id,
            CommandStatus::Succeeded {
                result: completion.result.clone(),
                revision,
                completed_at: now,
            },
        );
        let state = &mut slot.state;
        let command =
            state
                .inbox
                .get(&completion.command_id)
                .ok_or_else(|| CoreError::CommandNotFound {
                    identifier: completion.command_id.clone(),
                })?;
        let event_id = EntityCommand::completion_event_id(command);
        let event = EntityCommandOutboxRecord::new(EntityCommandCompleted::new(
            command,
            revision,
            completion.result,
            now,
        ));
        state.command_outbox.insert(event_id.clone(), event);
        outbox_index.insert(event_id, completion.mutation.entity.clone());
        outbox_entities.insert(completion.mutation.entity.clone());
        if completion.release_lock {
            slot.state.lock = None;
        }
        Ok(EntityStateMap::state_commit(
            &slot.state.entity,
            slot.state.revision,
        ))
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
        let (_, slot) = states
            .iter_mut()
            .find(|(_, slot)| slot.state.inbox.contains_key(command_id))
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: command_id.into(),
            })?;
        let command =
            slot.state
                .inbox
                .get(command_id)
                .ok_or_else(|| CoreError::CommandNotFound {
                    identifier: command_id.into(),
                })?;
        if command.status.is_terminal() {
            return Err(CoreError::CommandAlreadyTerminal {
                identifier: command_id.into(),
            });
        }
        let mut retry_run_at = None;
        let status = match retry {
            RetryDecision::Retry { run_at } => {
                retry_run_at = Some(run_at);
                CommandStatus::Pending
            }
            RetryDecision::Pause { reason } => CommandStatus::Failed {
                error: ErrorEvent {
                    message: format!("{reason}: {}", error.message),
                    ..error
                },
                completed_at: now,
            },
            RetryDecision::Fail => CommandStatus::Failed {
                error,
                completed_at: now,
            },
        };
        EntityStateMap::set_status(slot, command_id, status);
        if let Some(run_at) = retry_run_at
            && let Some(command) = slot.state.inbox.get_mut(command_id)
        {
            command.run_at = run_at;
        }
        slot.state.lock = None;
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
        let (_, slot) = states
            .iter_mut()
            .find(|(_, slot)| slot.state.inbox.contains_key(command_id))
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: command_id.into(),
            })?;
        let command =
            slot.state
                .inbox
                .get(command_id)
                .ok_or_else(|| CoreError::CommandNotFound {
                    identifier: command_id.into(),
                })?;
        if command.status.is_terminal() {
            return Ok(false);
        }
        EntityStateMap::set_status(
            slot,
            command_id,
            CommandStatus::Cancelled {
                reason: reason.into(),
                completed_at: now,
            },
        );
        slot.state.lock = None;
        Ok(true)
    }

    async fn stats(&self, _ctx: &NodeContext, entity: &EntityRef) -> Result<InboxStats, CoreError> {
        let states = self.data.states.lock().map_err(|_| CoreError::Store {
            reason: "entity state lock is poisoned".into(),
        })?;
        let Some(slot) = states.get(entity) else {
            return Ok(InboxStats {
                capacity: DEFAULT_MAX_INBOX_ENTRIES,
                ..InboxStats::default()
            });
        };
        let pending = slot
            .active
            .iter()
            .filter(|command_id| {
                slot.state
                    .inbox
                    .get(*command_id)
                    .is_some_and(|command| matches!(command.status, CommandStatus::Pending))
            })
            .count();
        let running =
            slot.active
                .iter()
                .filter(|command_id| {
                    slot.state.inbox.get(*command_id).is_some_and(|command| {
                        matches!(command.status, CommandStatus::Running { .. })
                    })
                })
                .count();
        let terminal = slot.state.inbox.len() - slot.active.len();
        Ok(InboxStats {
            pending,
            running,
            terminal,
            total: slot.state.inbox.len(),
            capacity: DEFAULT_MAX_INBOX_ENTRIES,
            next_seq: slot.state.next_command_seq,
            outbox_pending: slot.state.command_outbox.len(),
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
        let outbox_entities = self
            .data
            .outbox_entities
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "entity outbox entity lock is poisoned".into(),
            })?;
        let mut leased = Vec::new();
        for entity in outbox_entities.iter() {
            let Some(slot) = states.get_mut(entity) else {
                continue;
            };
            let state = &mut slot.state;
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
        let mut outbox_index = self
            .data
            .outbox_index
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "entity outbox index lock is poisoned".into(),
            })?;
        let mut outbox_entities =
            self.data
                .outbox_entities
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "entity outbox entity lock is poisoned".into(),
                })?;
        let entity =
            outbox_index
                .get(event_id)
                .cloned()
                .ok_or_else(|| CoreError::CommandNotFound {
                    identifier: event_id.into(),
                })?;
        let Some(slot) = states.get_mut(&entity) else {
            return Err(CoreError::CommandNotFound {
                identifier: event_id.into(),
            });
        };
        let Some(record) = slot.state.command_outbox.get(event_id) else {
            return Err(CoreError::CommandNotFound {
                identifier: event_id.into(),
            });
        };
        if record.lease.as_ref().map(|lease| &lease.delivery_token) != Some(&delivery_token) {
            return Err(CoreError::InvalidFencing);
        }
        slot.state.command_outbox.remove(event_id);
        outbox_index.remove(event_id);
        if slot.state.command_outbox.is_empty() {
            outbox_entities.remove(&entity);
        }
        Ok(())
    }
}

impl Default for InMemoryEntityInbox {
    fn default() -> Self {
        let store = InMemoryEntityStore::new();
        Self { data: store.data() }
    }
}

#[cfg(test)]
mod tests {
    use super::super::invoke::{EntityInvocationStatus, EntityInvoker};
    use super::reference;
    use crate::contracts::entity::{
        CommandCompletion, CommandStatus, EntityCommand, EntityCommandOutboxPort, EntityInboxPort,
        EntityLock, EntityLockRenewal, EntityLockRequest, EntityMutation,
        EntityOutboxDeliveryToken, LeasedCommand, LockHolder, RetryDecision,
    };
    use crate::contracts::ports::{
        EntityHandlerPort, EntityInvocationRequest, EntityInvocationResult, EntityStorePort,
    };
    use crate::domain::context::{
        EntityAccess, EntityKey, EntityRef, ExecutionContext, ExecutionRef, InvocationTarget,
        NodeContext,
    };
    use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
    use crate::domain::state::ErrorEvent;
    use crate::entity::in_memory::{InMemoryEntityInbox, InMemoryEntityStore};
    use crate::local::volatile::VolatileClock;
    use async_trait::async_trait;
    use chrono::Utc;
    use serde_json::{Value, json};
    use std::fmt::Debug as FmtDebug;
    use std::sync::Arc;
    use std::time::Duration;

    struct CounterHandler;

    #[async_trait]
    impl EntityHandlerPort for CounterHandler {
        async fn invoke(
            &self,
            _ctx: &NodeContext,
            request: EntityInvocationRequest,
        ) -> Result<EntityInvocationResult, CoreError> {
            let current = request
                .state
                .get("count")
                .and_then(Value::as_i64)
                .unwrap_or_default();
            let mut state = request.state;
            state.insert("count".into(), json!(current + 1));
            Ok(EntityInvocationResult {
                state,
                output: Some(json!({"count": current + 1})),
            })
        }
    }

    fn entity() -> EntityRef {
        EntityRef::new(
            "org",
            "project",
            "default",
            "prod",
            "counter",
            EntityKey::new("key").expect("key"),
        )
        .expect("entity")
    }

    fn context() -> (NodeContext, ExecutionRef) {
        let execution = ExecutionRef::new("entity-test", "run-0").expect("execution");
        let context = NodeContext {
            execution: ExecutionContext {
                execution: execution.clone(),
                ..ExecutionContext::default()
            },
            ..NodeContext::default()
        };
        (context, execution)
    }

    fn assert_same<T: FmtDebug>(label: &str, current: &T, reference: &T) {
        assert_eq!(
            format!("{current:?}"),
            format!("{reference:?}"),
            "differential mismatch for {label}"
        );
    }

    async fn acquire_both(
        current: &InMemoryEntityStore,
        reference: &reference::InMemoryEntityStore,
        context: &NodeContext,
        entity: &EntityRef,
        holder: &LockHolder,
        now: chrono::DateTime<Utc>,
    ) -> Result<Option<EntityLock>, CoreError> {
        let request = || EntityLockRequest {
            entity: entity.clone(),
            holder: holder.clone(),
            now,
            lease: Duration::from_secs(10),
            fencing_token: None,
        };
        let current_lock = current.acquire(context, request()).await;
        let reference_lock = reference.acquire(context, request()).await;
        assert_same("acquire", &current_lock, &reference_lock);
        current_lock
    }

    fn test_error(attempt: u32) -> ErrorEvent {
        ErrorEvent {
            code: ErrorCode::Internal,
            phase: ErrorPhase::NodeRun,
            message: format!("differential failure {attempt}"),
            attempt: i32::try_from(attempt).expect("test attempt fits in i32"),
            behavior: None,
            next_attempt_at: None,
            details: Default::default(),
        }
    }

    fn retry_choice(choice: u64, now: chrono::DateTime<Utc>) -> RetryDecision {
        match choice % 3 {
            0 => RetryDecision::retry_at(now + chrono::Duration::seconds(2)),
            1 => RetryDecision::Pause {
                reason: "differential pause".into(),
            },
            _ => RetryDecision::Fail,
        }
    }

    #[tokio::test]
    async fn exclusive_commands_are_deduplicated_and_published_to_outbox() {
        let store = InMemoryEntityStore::new();
        let inbox = InMemoryEntityInbox::new(&store);
        let invoker = EntityInvoker {
            store: store.clone(),
            inbox: inbox.clone(),
            handler: Arc::new(CounterHandler),
        };
        let (context, execution) = context();
        let target = InvocationTarget::Entity {
            organization_id: "org".into(),
            project_id: "project".into(),
            environment: "prod".into(),
            service: "counter".into(),
            key: EntityKey::new("key").expect("key"),
            handler: "increment".into(),
            access: EntityAccess::Exclusive,
            scope: None,
        };

        let first = invoker
            .invoke(
                &context,
                &target,
                json!(null),
                execution.clone(),
                "command-1".into(),
            )
            .await
            .expect("first invocation");
        let duplicate = invoker
            .invoke(
                &context,
                &target,
                json!(null),
                execution,
                "command-1".into(),
            )
            .await
            .expect("duplicate invocation");
        let state = store
            .read(&context, &entity())
            .await
            .expect("state")
            .expect("state exists");
        let leased = inbox
            .lease_outbox(&context, "test-consumer", Duration::from_secs(30), 10)
            .await
            .expect("outbox lease");

        assert_eq!(first.revision, 1);
        assert!(matches!(
            duplicate.status,
            EntityInvocationStatus::Deduplicated
        ));
        assert_eq!(state.0.get("count"), Some(&json!(1)));
        assert_eq!(leased.len(), 1);
        inbox
            .ack_outbox(
                &context,
                &leased[0].event.event_id,
                leased[0].delivery_token.clone(),
            )
            .await
            .expect("outbox ack");
    }

    #[tokio::test]
    async fn expired_commands_become_terminal_without_running_the_handler() {
        let store = InMemoryEntityStore::new();
        let inbox = InMemoryEntityInbox::new(&store);
        let (context, _) = context();
        let now = Utc::now();
        let mut command =
            EntityCommand::new(entity(), "increment", Value::Null).with_command_id("expired");
        command.enqueued_at = now - chrono::Duration::seconds(2);
        command.expires_at = Some(now - chrono::Duration::seconds(1));
        inbox.enqueue(&context, command).await.expect("enqueue");

        let holder = LockHolder::StateMutation {
            mutation_id: "worker".into(),
        };
        store
            .acquire(
                &context,
                EntityLockRequest {
                    entity: entity(),
                    holder: holder.clone(),
                    now,
                    lease: Duration::from_secs(30),
                    fencing_token: None,
                },
            )
            .await
            .expect("acquire")
            .expect("lock");

        let next = inbox
            .next(
                &context,
                &entity(),
                &holder.describe(),
                Duration::from_secs(30),
            )
            .await
            .expect("claim");
        let receipt = inbox
            .lookup(&context, &entity(), "expired")
            .await
            .expect("lookup")
            .expect("receipt");

        assert!(next.is_none());
        assert!(matches!(
            receipt.status,
            CommandStatus::Failed { error, .. } if error.code == ErrorCode::DeadlineExpired
        ));
    }

    #[tokio::test]
    async fn in_memory_entity_expiry_uses_the_live_authority_clock() {
        // Arrange
        let store = InMemoryEntityStore::new();
        let inbox = InMemoryEntityInbox::new(&store);
        let now = chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("timestamp");
        let later = now + chrono::Duration::seconds(2);
        let clock = Arc::new(VolatileClock::at(now));
        let (mut context, _) = context();
        context.clock = clock.clone();
        let command = EntityCommand::new_at(entity(), "increment", Value::Null, now)
            .with_command_id("authority-expiry")
            .with_expires_at(now + chrono::Duration::seconds(1));
        inbox.enqueue(&context, command).await.expect("enqueue");
        let holder = LockHolder::StateMutation {
            mutation_id: "authority-worker".into(),
        };
        store
            .acquire(
                &context,
                EntityLockRequest {
                    entity: entity(),
                    holder: holder.clone(),
                    now,
                    lease: Duration::from_secs(30),
                    fencing_token: None,
                },
            )
            .await
            .expect("acquire")
            .expect("lock");

        // Act
        clock.set(later);
        let next = inbox
            .next(
                &context,
                &entity(),
                &holder.describe(),
                Duration::from_secs(30),
            )
            .await
            .expect("claim");
        let receipt = inbox
            .lookup(&context, &entity(), "authority-expiry")
            .await
            .expect("lookup")
            .expect("receipt");

        // Assert
        assert!(next.is_none());
        assert!(matches!(
            receipt.status,
            CommandStatus::Failed { error, .. } if error.code == ErrorCode::DeadlineExpired
        ));
    }

    #[tokio::test]
    async fn the_command_runner_drains_pending_commands_with_retryable_failures() {
        let store = InMemoryEntityStore::new();
        let inbox = InMemoryEntityInbox::new(&store);
        let handler = Arc::new(CounterHandler);
        let invoker = EntityInvoker {
            store: store.clone(),
            inbox: inbox.clone(),
            handler,
        };
        let (context, execution) = context();
        let mut command_context = context.execution.clone();
        command_context.execution = execution;
        inbox
            .enqueue(
                &context,
                EntityCommand::new(entity(), "increment", Value::Null)
                    .with_command_id("queued")
                    .with_context(command_context),
            )
            .await
            .expect("enqueue");

        let results = invoker
            .command_runner()
            .drain(&context, &entity(), "worker-1", 4)
            .await
            .expect("drain");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].revision, 1);
    }

    #[tokio::test]
    async fn entity_store_and_inbox_cover_lock_commit_retry_cancel_and_outbox_boundaries() {
        // Arrange
        let store = InMemoryEntityStore::new();
        let inbox = InMemoryEntityInbox::new(&store);
        let now = chrono::DateTime::from_timestamp(1_700_000_100, 0).expect("timestamp");
        let later = now + chrono::Duration::seconds(40);
        let clock = Arc::new(VolatileClock::at(now));
        let (mut context, _) = context();
        context.clock = clock.clone();
        let entity = entity();
        let holder = LockHolder::StateMutation {
            mutation_id: "state-worker".into(),
        };
        let lock = store
            .acquire(
                &context,
                EntityLockRequest {
                    entity: entity.clone(),
                    holder: holder.clone(),
                    now,
                    lease: Duration::from_secs(30),
                    fencing_token: None,
                },
            )
            .await
            .expect("acquire")
            .expect("lock");
        let token = lock.fencing_token.clone();

        // Act
        let renewed = store
            .renew(
                &context,
                EntityLockRenewal {
                    entity: entity.clone(),
                    holder: holder.clone(),
                    fencing_token: token.clone(),
                    now,
                    lease: Duration::from_secs(30),
                },
            )
            .await
            .expect("renew")
            .expect("renewed lock");
        let rejected_renew = store
            .renew(
                &context,
                EntityLockRenewal {
                    entity: entity.clone(),
                    holder: LockHolder::StateMutation {
                        mutation_id: "other-worker".into(),
                    },
                    fencing_token: token.clone(),
                    now,
                    lease: Duration::from_secs(30),
                },
            )
            .await
            .expect("rejected renew");
        let committed = store
            .commit(
                &context,
                EntityMutation {
                    entity: entity.clone(),
                    expected_revision: 0,
                    fencing_token: token.clone(),
                    state: serde_json::Map::from_iter([("count".into(), json!(1))]),
                },
            )
            .await
            .expect("commit");
        let conflict = store
            .commit(
                &context,
                EntityMutation {
                    entity: entity.clone(),
                    expected_revision: 0,
                    fencing_token: token.clone(),
                    state: serde_json::Map::new(),
                },
            )
            .await
            .expect_err("revision conflict");
        let read = store.read(&context, &entity).await.expect("read");
        let command = EntityCommand::new_at(entity.clone(), "increment", Value::Null, now)
            .with_command_id("complete");
        let first_receipt = inbox.enqueue(&context, command).await.expect("enqueue");
        let duplicate_receipt = inbox
            .enqueue(
                &context,
                EntityCommand::new_at(entity.clone(), "increment", Value::Null, now)
                    .with_command_id("complete"),
            )
            .await
            .expect("duplicate enqueue");
        let wrong_holder_claim = inbox
            .claim(
                &context,
                &entity,
                "complete",
                "stateMutation:other-worker",
                Duration::from_secs(30),
            )
            .await
            .expect("wrong holder claim");
        let claimed = inbox
            .claim(
                &context,
                &entity,
                "complete",
                &holder.describe(),
                Duration::from_secs(30),
            )
            .await
            .expect("claim")
            .expect("claimed command");
        let completion = inbox
            .complete(
                &context,
                CommandCompletion {
                    command_id: "complete".into(),
                    fencing_token: token.clone(),
                    mutation: EntityMutation {
                        entity: entity.clone(),
                        expected_revision: committed.revision,
                        fencing_token: token.clone(),
                        state: serde_json::Map::from_iter([("count".into(), json!(2))]),
                    },
                    result: json!({"ok": true}),
                    release_lock: false,
                },
            )
            .await
            .expect("complete");
        let terminal_completion = inbox
            .complete(
                &context,
                CommandCompletion {
                    command_id: "complete".into(),
                    fencing_token: token.clone(),
                    mutation: EntityMutation {
                        entity: entity.clone(),
                        expected_revision: completion.revision,
                        fencing_token: token.clone(),
                        state: serde_json::Map::new(),
                    },
                    result: Value::Null,
                    release_lock: false,
                },
            )
            .await
            .expect_err("terminal completion");
        let stats_after_completion = inbox.stats(&context, &entity).await.expect("stats");
        let leased = inbox
            .lease_outbox(&context, "consumer", Duration::from_secs(30), 1)
            .await
            .expect("lease outbox");
        let blocked_lease = inbox
            .lease_outbox(&context, "other-consumer", Duration::from_secs(30), 1)
            .await
            .expect("blocked lease");
        let wrong_ack = inbox
            .ack_outbox(
                &context,
                &leased[0].event.event_id,
                EntityOutboxDeliveryToken(99),
            )
            .await
            .expect_err("wrong delivery token");
        clock.set(later);
        let expired_lease = inbox
            .lease_outbox(&context, "other-consumer", Duration::from_secs(30), 1)
            .await
            .expect("expired lease");
        let acked = inbox
            .ack_outbox(
                &context,
                &expired_lease[0].event.event_id,
                expired_lease[0].delivery_token.clone(),
            )
            .await;
        let retry = EntityCommand::new_at(entity.clone(), "increment", Value::Null, later)
            .with_command_id("retry");
        inbox.enqueue(&context, retry).await.expect("retry enqueue");
        let retry_result = inbox
            .fail(
                &context,
                "retry",
                ErrorEvent {
                    code: ErrorCode::Internal,
                    phase: ErrorPhase::NodeRun,
                    message: "retry".into(),
                    attempt: 1,
                    behavior: None,
                    next_attempt_at: None,
                    details: Default::default(),
                },
                RetryDecision::retry_at(later + chrono::Duration::seconds(1)),
            )
            .await;
        let pause = EntityCommand::new_at(entity.clone(), "increment", Value::Null, later)
            .with_command_id("pause");
        inbox.enqueue(&context, pause).await.expect("pause enqueue");
        let pause_result = inbox
            .fail(
                &context,
                "pause",
                ErrorEvent {
                    code: ErrorCode::Internal,
                    phase: ErrorPhase::NodeRun,
                    message: "pause".into(),
                    attempt: 1,
                    behavior: None,
                    next_attempt_at: None,
                    details: Default::default(),
                },
                RetryDecision::Pause {
                    reason: "manual".into(),
                },
            )
            .await;
        let failed = EntityCommand::new_at(entity.clone(), "increment", Value::Null, later)
            .with_command_id("failed");
        inbox
            .enqueue(&context, failed)
            .await
            .expect("failed enqueue");
        let fail_result = inbox
            .fail(
                &context,
                "failed",
                ErrorEvent {
                    code: ErrorCode::Internal,
                    phase: ErrorPhase::NodeRun,
                    message: "failed".into(),
                    attempt: 1,
                    behavior: None,
                    next_attempt_at: None,
                    details: Default::default(),
                },
                RetryDecision::Fail,
            )
            .await;
        let cancelled = EntityCommand::new_at(entity.clone(), "increment", Value::Null, later)
            .with_command_id("cancelled");
        inbox
            .enqueue(&context, cancelled)
            .await
            .expect("cancel enqueue");
        let cancelled_once = inbox.cancel(&context, "cancelled", "operator").await;
        let cancelled_twice = inbox.cancel(&context, "cancelled", "operator").await;
        let released = store.release(&context, &entity, &token).await;

        // Assert
        assert_eq!(renewed.fencing_token, token);
        assert!(rejected_renew.is_none());
        assert_eq!(committed.revision, 1);
        assert!(matches!(conflict, CoreError::EntityConflict));
        assert_eq!(read.expect("entity read").1, 1);
        assert_eq!(first_receipt.seq, 1);
        assert!(duplicate_receipt.duplicate);
        assert!(wrong_holder_claim.is_none());
        assert_eq!(claimed.attempt, 1);
        assert_eq!(completion.revision, 2);
        assert!(matches!(
            terminal_completion,
            CoreError::CommandAlreadyTerminal { .. }
        ));
        assert_eq!(stats_after_completion.outbox_pending, 1);
        assert!(blocked_lease.is_empty());
        assert!(matches!(wrong_ack, CoreError::InvalidFencing));
        assert!(acked.is_ok());
        assert_eq!(expired_lease.len(), 1);
        assert!(retry_result.is_ok());
        assert!(pause_result.is_ok());
        assert!(fail_result.is_ok());
        assert!(cancelled_once.expect("cancel result"));
        assert!(!cancelled_twice.expect("second cancel"));
        assert!(released.is_ok());
        assert_eq!(
            inbox
                .lookup(&context, &entity, "complete")
                .await
                .expect("lookup")
                .expect("completed receipt")
                .status
                .result(),
            Some(&json!({"ok": true}))
        );
    }

    #[tokio::test]
    async fn inbox_indexes_match_the_baseline_for_randomized_operations() {
        let current_store = InMemoryEntityStore::new();
        let current_inbox = InMemoryEntityInbox::new(&current_store);
        let reference_store = reference::InMemoryEntityStore::new();
        let reference_inbox = reference::InMemoryEntityInbox::new(&reference_store);
        let target = entity();
        let mut now = chrono::DateTime::from_timestamp(1_700_000_500, 0).expect("timestamp");
        let clock = Arc::new(VolatileClock::at(now));
        let (mut context, _) = context();
        context.clock = clock.clone();
        let holder = LockHolder::StateMutation {
            mutation_id: "differential-worker".into(),
        };
        let holder_name = holder.describe();
        let mut random = 0x9e37_79b9_7f4a_7c15_u64;

        for step in 0..192_u32 {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let operation = random % 7;
            let command_id = format!("command-{}", (random >> 8) % 16);
            match operation {
                0 => {
                    let command =
                        EntityCommand::new_at(target.clone(), "increment", Value::Null, now)
                            .with_command_id(command_id)
                            .with_expires_at(
                                now + chrono::Duration::seconds(5 + i64::from(step % 7)),
                            );
                    let current = current_inbox.enqueue(&context, command.clone()).await;
                    let reference = reference_inbox.enqueue(&context, command).await;
                    assert_same("enqueue", &current, &reference);
                }
                1 => {
                    acquire_both(
                        &current_store,
                        &reference_store,
                        &context,
                        &target,
                        &holder,
                        now,
                    )
                    .await
                    .expect("current acquire")
                    .expect("lock acquired");
                    let current = current_inbox
                        .claim(
                            &context,
                            &target,
                            &command_id,
                            &holder_name,
                            Duration::from_secs(10),
                        )
                        .await;
                    let reference = reference_inbox
                        .claim(
                            &context,
                            &target,
                            &command_id,
                            &holder_name,
                            Duration::from_secs(10),
                        )
                        .await;
                    assert_same("claim", &current, &reference);
                }
                2 => {
                    acquire_both(
                        &current_store,
                        &reference_store,
                        &context,
                        &target,
                        &holder,
                        now,
                    )
                    .await
                    .expect("current acquire")
                    .expect("lock acquired");
                    let current = current_inbox
                        .claim(
                            &context,
                            &target,
                            &command_id,
                            &holder_name,
                            Duration::from_secs(10),
                        )
                        .await;
                    let reference = reference_inbox
                        .claim(
                            &context,
                            &target,
                            &command_id,
                            &holder_name,
                            Duration::from_secs(10),
                        )
                        .await;
                    assert_same("claim before complete", &current, &reference);
                    if let Some(leased) = current.expect("current claim") {
                        let state = current_store
                            .load(&context, &target)
                            .await
                            .expect("load entity state")
                            .expect("entity state exists");
                        let completion = |release_lock| CommandCompletion {
                            command_id: command_id.clone(),
                            fencing_token: leased.fencing_token.clone(),
                            mutation: EntityMutation {
                                entity: target.clone(),
                                expected_revision: state.revision,
                                fencing_token: leased.fencing_token.clone(),
                                state: serde_json::Map::from_iter([("step".into(), json!(step))]),
                            },
                            result: json!({"step": step}),
                            release_lock,
                        };
                        let release_lock = random & 0x1000 != 0;
                        let current = current_inbox
                            .complete(&context, completion(release_lock))
                            .await;
                        let reference = reference_inbox
                            .complete(&context, completion(release_lock))
                            .await;
                        assert_same("complete", &current, &reference);
                    }
                }
                3 => {
                    let current = current_inbox
                        .fail(
                            &context,
                            &command_id,
                            test_error(step),
                            retry_choice(random, now),
                        )
                        .await;
                    let reference = reference_inbox
                        .fail(
                            &context,
                            &command_id,
                            test_error(step),
                            retry_choice(random, now),
                        )
                        .await;
                    assert_same("fail", &current, &reference);
                }
                4 => {
                    let current = current_inbox
                        .cancel(&context, &command_id, "differential cancel")
                        .await;
                    let reference = reference_inbox
                        .cancel(&context, &command_id, "differential cancel")
                        .await;
                    assert_same("cancel", &current, &reference);
                }
                5 => {
                    now += chrono::Duration::seconds(
                        1 + i64::try_from(random % 4).expect("random step fits in i64"),
                    );
                    clock.set(now);
                    acquire_both(
                        &current_store,
                        &reference_store,
                        &context,
                        &target,
                        &holder,
                        now,
                    )
                    .await
                    .expect("current acquire")
                    .expect("lock acquired");
                    let current = current_inbox
                        .next(&context, &target, &holder_name, Duration::from_secs(10))
                        .await;
                    let reference = reference_inbox
                        .next(&context, &target, &holder_name, Duration::from_secs(10))
                        .await;
                    assert_same("clock advance and next", &current, &reference);
                }
                _ => {
                    let current = current_inbox.stats(&context, &target).await;
                    let reference = reference_inbox.stats(&context, &target).await;
                    assert_same("stats", &current, &reference);
                }
            }

            let current_state = current_store.load(&context, &target).await;
            let reference_state = reference_store.load(&context, &target).await;
            assert_same("entity state", &current_state, &reference_state);
            let current_stats = current_inbox.stats(&context, &target).await;
            let reference_stats = reference_inbox.stats(&context, &target).await;
            assert_same("inbox stats", &current_stats, &reference_stats);
            for index in 0..16 {
                let id = format!("command-{index}");
                let current = current_inbox.lookup(&context, &target, &id).await;
                let reference = reference_inbox.lookup(&context, &target, &id).await;
                assert_same("lookup", &current, &reference);
            }
        }

        let outbox_command = EntityCommand::new_at(target.clone(), "increment", Value::Null, now)
            .with_command_id("differential-outbox");
        let current = current_inbox
            .enqueue(&context, outbox_command.clone())
            .await;
        let reference = reference_inbox.enqueue(&context, outbox_command).await;
        assert_same("outbox enqueue", &current, &reference);
        acquire_both(
            &current_store,
            &reference_store,
            &context,
            &target,
            &holder,
            now,
        )
        .await
        .expect("current acquire")
        .expect("lock acquired");
        let current_claim = current_inbox
            .claim(
                &context,
                &target,
                "differential-outbox",
                &holder_name,
                Duration::from_secs(10),
            )
            .await
            .expect("claim outbox command")
            .expect("outbox command lease");
        let reference_claim = reference_inbox
            .claim(
                &context,
                &target,
                "differential-outbox",
                &holder_name,
                Duration::from_secs(10),
            )
            .await
            .expect("claim reference outbox command")
            .expect("reference outbox command lease");
        assert_same("outbox claim", &current_claim, &reference_claim);
        let state = current_store
            .load(&context, &target)
            .await
            .expect("load outbox state")
            .expect("outbox state exists");
        let completion = |leased: &LeasedCommand| CommandCompletion {
            command_id: "differential-outbox".into(),
            fencing_token: leased.fencing_token.clone(),
            mutation: EntityMutation {
                entity: target.clone(),
                expected_revision: state.revision,
                fencing_token: leased.fencing_token.clone(),
                state: state.state.clone(),
            },
            result: json!({"outbox": true}),
            release_lock: false,
        };
        let current = current_inbox
            .complete(&context, completion(&current_claim))
            .await;
        let reference = reference_inbox
            .complete(&context, completion(&reference_claim))
            .await;
        assert_same("outbox completion", &current, &reference);

        let current_leases = current_inbox
            .lease_outbox(
                &context,
                "differential-consumer",
                Duration::from_secs(30),
                128,
            )
            .await;
        let reference_leases = reference_inbox
            .lease_outbox(
                &context,
                "differential-consumer",
                Duration::from_secs(30),
                128,
            )
            .await;
        assert_same("outbox lease", &current_leases, &reference_leases);
        for leased in current_leases.expect("lease current outbox") {
            let current = current_inbox
                .ack_outbox(
                    &context,
                    &leased.event.event_id,
                    leased.delivery_token.clone(),
                )
                .await;
            let reference = reference_inbox
                .ack_outbox(&context, &leased.event.event_id, leased.delivery_token)
                .await;
            assert_same("outbox ack", &current, &reference);
        }
        let current_empty = current_inbox
            .lease_outbox(
                &context,
                "differential-consumer",
                Duration::from_secs(30),
                128,
            )
            .await;
        let reference_empty = reference_inbox
            .lease_outbox(
                &context,
                "differential-consumer",
                Duration::from_secs(30),
                128,
            )
            .await;
        assert_same("empty outbox lease", &current_empty, &reference_empty);
    }
}
