//! PostgreSQL persistence for entity state, command inboxes, and completion outboxes.

use crate::storage_postgres_implementation::PostgresModule;
use crate::storage_postgres_implementation::PostgresStorageError;
use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{
    context::{EntityKey, EntityRef, NodeContext},
    error::{CoreError, ErrorCode, ErrorPhase},
    state::{ErrorEvent, FencingToken, StateCommit, StateScope},
    utils::JsonMap,
};
use flektor_contracts::{
    entity::{
        CommandCompletion, CommandReceipt, CommandStatus, DEFAULT_MAX_INBOX_ENTRIES,
        ENTITY_SCHEMA_VERSION, EntityCommand, EntityCommandCompleted, EntityCommandOutboxPort,
        EntityCommandOutboxRecord, EntityCommit, EntityInboxPort, EntityLock, EntityLockRenewal,
        EntityLockRequest, EntityMutation, EntityOutboxDeliveryToken, EntityOutboxLease,
        EntityState, InboxStats, LeasedCommand, LeasedEntityCommandEvent, RetryDecision,
    },
    ports::EntityStorePort,
};
use serde_json::Value;
use sqlx::{PgConnection, Postgres, QueryBuilder, Row, types::Json};

use crate::storage_postgres_implementation::PostgresStorage;

pub const MAX_POSTGRES_ENTITY_OUTBOX_BATCH: usize = 256;

#[derive(Clone)]
struct EntityStorage {
    storage: PostgresStorage,
}

impl EntityStorage {
    fn new(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    fn key_predicate(query: &mut QueryBuilder<Postgres>, entity: &EntityRef) {
        query
            .push("organization_id = ")
            .push_bind(&entity.organization_id)
            .push(" AND project_id = ")
            .push_bind(&entity.project_id)
            .push(" AND namespace = ")
            .push_bind(&entity.namespace)
            .push(" AND environment = ")
            .push_bind(&entity.environment)
            .push(" AND service = ")
            .push_bind(&entity.service)
            .push(" AND entity_key = ")
            .push_bind(entity.key.as_str());
    }

    fn empty_state(entity: &EntityRef, now: DateTime<Utc>) -> EntityState {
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

    async fn load_on(
        connection: &mut PgConnection,
        entity: &EntityRef,
        for_update: bool,
    ) -> Result<Option<EntityState>, CoreError> {
        let mut query =
            QueryBuilder::<Postgres>::new("SELECT entity_json FROM flektor_entities WHERE ");
        Self::key_predicate(&mut query, entity);
        if for_update {
            query.push(" FOR UPDATE");
        }
        let row = query
            .build()
            .fetch_optional(connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| {
            let value = row
                .try_get::<Json<Value>, _>("entity_json")
                .map_err(PostgresStorage::core_sqlx)?
                .0;
            PostgresStorage::decode(value)
        })
        .transpose()
    }

    async fn ensure_on(
        connection: &mut PgConnection,
        entity: &EntityRef,
        now: DateTime<Utc>,
    ) -> Result<EntityState, CoreError> {
        entity.validate()?;
        let state = Self::empty_state(entity, now);
        let entity_json = Json(PostgresStorage::encode(&state)?);
        sqlx::query(
            "INSERT INTO flektor_entities
             (organization_id, project_id, namespace, environment, service, entity_key,
              revision, entity_json, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, 0, $7, $8, $8)
             ON CONFLICT (organization_id, project_id, namespace, environment, service, entity_key)
             DO NOTHING",
        )
        .bind(&entity.organization_id)
        .bind(&entity.project_id)
        .bind(&entity.namespace)
        .bind(&entity.environment)
        .bind(&entity.service)
        .bind(entity.key.as_str())
        .bind(entity_json)
        .bind(now)
        .execute(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Self::load_on(connection, entity, true)
            .await?
            .ok_or(CoreError::EntityConflict)
    }

    async fn save_on(
        connection: &mut PgConnection,
        state: &EntityState,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let entity_json = Json(PostgresStorage::encode(state)?);
        let mut query = QueryBuilder::<Postgres>::new("UPDATE flektor_entities SET revision = ");
        query
            .push_bind(state.revision)
            .push(", entity_json = ")
            .push_bind(entity_json)
            .push(", updated_at = ")
            .push_bind(now)
            .push(" WHERE ");
        Self::key_predicate(&mut query, &state.entity);
        let result = query
            .build()
            .execute(connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        if result.rows_affected() != 1 {
            return Err(CoreError::EntityConflict);
        }
        Ok(())
    }

    async fn find_command_on(
        connection: &mut PgConnection,
        command_id: &str,
    ) -> Result<Option<EntityState>, CoreError> {
        let row = sqlx::query(
            "SELECT entity_json FROM flektor_entities
             WHERE entity_json -> 'inbox' ? $1
             ORDER BY organization_id, project_id, namespace, environment, service, entity_key
             LIMIT 1 FOR UPDATE",
        )
        .bind(command_id)
        .fetch_optional(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| {
            let value = row
                .try_get::<Json<Value>, _>("entity_json")
                .map_err(PostgresStorage::core_sqlx)?
                .0;
            PostgresStorage::decode(value)
        })
        .transpose()
    }

    fn lease_until(now: DateTime<Utc>, lease: Duration) -> DateTime<Utc> {
        now + ChronoDuration::from_std(lease).unwrap_or_else(|_| ChronoDuration::zero())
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
                attempt: i32::try_from(attempt).unwrap_or(i32::MAX),
                behavior: None,
                next_attempt_at: None,
                details: Default::default(),
            },
            completed_at: now,
        };
    }

    async fn load_outbox_on(
        connection: &mut PgConnection,
        entity: &EntityRef,
    ) -> Result<Vec<(String, EntityCommandOutboxRecord)>, CoreError> {
        let mut query = QueryBuilder::<Postgres>::new(
            "SELECT event_id, record_json FROM flektor_entity_command_outbox WHERE ",
        );
        Self::key_predicate(&mut query, entity);
        query.push(" ORDER BY created_at, event_id");
        query
            .build()
            .fetch_all(connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?
            .into_iter()
            .map(|row| {
                let event_id = row
                    .try_get::<String, _>("event_id")
                    .map_err(PostgresStorage::core_sqlx)?;
                let value = row
                    .try_get::<Json<Value>, _>("record_json")
                    .map_err(PostgresStorage::core_sqlx)?
                    .0;
                let record = PostgresStorage::decode(value)?;
                Ok((event_id, record))
            })
            .collect()
    }

    async fn sync_outbox_on(
        connection: &mut PgConnection,
        state: &mut EntityState,
    ) -> Result<(), CoreError> {
        state.command_outbox = Self::load_outbox_on(connection, &state.entity)
            .await?
            .into_iter()
            .collect();
        Ok(())
    }

    async fn persist_outbox_record_on(
        connection: &mut PgConnection,
        entity: &EntityRef,
        event_id: &str,
        record: &EntityCommandOutboxRecord,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let record_json = Json(PostgresStorage::encode(record)?);
        sqlx::query(
            "INSERT INTO flektor_entity_command_outbox
             (event_id, organization_id, project_id, namespace, environment, service,
              entity_key, record_json, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)
             ON CONFLICT (event_id) DO UPDATE
             SET record_json = EXCLUDED.record_json, updated_at = EXCLUDED.updated_at",
        )
        .bind(event_id)
        .bind(&entity.organization_id)
        .bind(&entity.project_id)
        .bind(&entity.namespace)
        .bind(&entity.environment)
        .bind(&entity.service)
        .bind(entity.key.as_str())
        .bind(record_json)
        .bind(now)
        .execute(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn delete_outbox_record_on(
        connection: &mut PgConnection,
        event_id: &str,
    ) -> Result<(), CoreError> {
        sqlx::query("DELETE FROM flektor_entity_command_outbox WHERE event_id = $1")
            .bind(event_id)
            .execute(connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn persist_outbox_view_on(
        connection: &mut PgConnection,
        entity: &EntityRef,
        event_id: &str,
        record: Option<&EntityCommandOutboxRecord>,
    ) -> Result<(), CoreError> {
        Self::load_on(connection, entity, true)
            .await?
            .ok_or(CoreError::CommandNotFound {
                identifier: event_id.into(),
            })?;
        let mut query = QueryBuilder::<Postgres>::new("UPDATE flektor_entities SET entity_json = ");
        if let Some(record) = record {
            query
                .push("jsonb_set(entity_json, ARRAY['commandOutbox', ")
                .push_bind(event_id)
                .push("], ")
                .push_bind(Json(PostgresStorage::encode(record)?))
                .push(", true)");
        } else {
            query
                .push("entity_json #- ARRAY['commandOutbox', ")
                .push_bind(event_id)
                .push("]");
        }
        query.push(", updated_at = now() WHERE ");
        Self::key_predicate(&mut query, entity);
        query
            .build()
            .execute(connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct PostgresEntityStore {
    entities: EntityStorage,
}

impl PostgresEntityStore {
    pub fn new(storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Entities)?;
        Ok(Self {
            entities: EntityStorage::new(storage),
        })
    }
}

#[derive(Clone)]
pub struct PostgresEntityInbox {
    entities: EntityStorage,
}

impl PostgresEntityInbox {
    pub fn new(storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Entities)?;
        Ok(Self {
            entities: EntityStorage::new(storage),
        })
    }

    async fn claim_inner(
        &self,
        entity: &EntityRef,
        command_id: Option<&str>,
        holder: &str,
        lease: Duration,
        now: DateTime<Utc>,
    ) -> Result<Option<LeasedCommand>, CoreError> {
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let Some(mut state) = EntityStorage::load_on(&mut tx, entity, true).await? else {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        let Some(lock) = &state.lock else {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        if !lock.is_live(now) || lock.holder.describe() != holder {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        }
        for command in state.inbox.values_mut() {
            let attempt = state
                .command_attempts
                .get(&command.command_id)
                .copied()
                .unwrap_or_default();
            if command
                .expires_at
                .is_some_and(|expires_at| expires_at <= now)
                && !command.status.is_terminal()
            {
                EntityStorage::expire_command(command, attempt, now);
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
            EntityStorage::save_on(&mut tx, &state, now).await?;
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        let attempt = state
            .command_attempts
            .entry(selected.clone())
            .and_modify(|attempt| *attempt = attempt.saturating_add(1))
            .or_insert(1);
        let expires_at = EntityStorage::lease_until(now, lease);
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
        let leased = LeasedCommand {
            command: command.clone(),
            fencing_token: lock.fencing_token.clone(),
            lease_expires_at: expires_at,
            attempt: *attempt,
        };
        EntityStorage::save_on(&mut tx, &state, now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(Some(leased))
    }
}

#[derive(Clone)]
pub struct PostgresEntityCommandOutbox {
    entities: EntityStorage,
}

impl PostgresEntityCommandOutbox {
    pub fn new(storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Entities)?;
        Ok(Self {
            entities: EntityStorage::new(storage),
        })
    }
}

#[async_trait]
impl EntityStorePort for PostgresEntityStore {
    async fn load(
        &self,
        _ctx: &NodeContext,
        entity: &EntityRef,
    ) -> Result<Option<EntityState>, CoreError> {
        entity.validate()?;
        let mut connection = self
            .entities
            .storage
            .pool
            .acquire()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        EntityStorage::load_on(&mut connection, entity, false).await
    }

    async fn acquire(
        &self,
        _ctx: &NodeContext,
        request: EntityLockRequest,
    ) -> Result<Option<EntityLock>, CoreError> {
        request.entity.validate()?;
        request.holder.validate()?;
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut state = EntityStorage::ensure_on(&mut tx, &request.entity, request.now).await?;
        if let Some(lock) = &mut state.lock {
            if lock.is_live(request.now) {
                if lock.holder.describe() == request.holder.describe()
                    && request
                        .fencing_token
                        .as_ref()
                        .is_none_or(|token| token == &lock.fencing_token)
                {
                    lock.expires_at = EntityStorage::lease_until(request.now, request.lease);
                    let result = lock.clone();
                    EntityStorage::save_on(&mut tx, &state, request.now).await?;
                    tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
                    return Ok(Some(result));
                }
                tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
                return Ok(None);
            }
            if request
                .fencing_token
                .as_ref()
                .is_some_and(|token| token != &lock.fencing_token)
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
            expires_at: EntityStorage::lease_until(request.now, request.lease),
        };
        state.lock = Some(lock.clone());
        EntityStorage::save_on(&mut tx, &state, request.now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(Some(lock))
    }

    async fn renew(
        &self,
        _ctx: &NodeContext,
        request: EntityLockRenewal,
    ) -> Result<Option<EntityLock>, CoreError> {
        request.entity.validate()?;
        request.holder.validate()?;
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let Some(mut state) = EntityStorage::load_on(&mut tx, &request.entity, true).await? else {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        let Some(lock) = &mut state.lock else {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        if !lock.is_live(request.now)
            || lock.holder != request.holder
            || lock.fencing_token != request.fencing_token
        {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        }
        lock.expires_at = EntityStorage::lease_until(request.now, request.lease);
        let result = lock.clone();
        EntityStorage::save_on(&mut tx, &state, request.now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(Some(result))
    }

    async fn release(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
        token: &FencingToken,
    ) -> Result<(), CoreError> {
        entity.validate()?;
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let Some(mut state) = EntityStorage::load_on(&mut tx, entity, true).await? else {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(());
        };
        match &state.lock {
            Some(lock) if &lock.fencing_token == token => state.lock = None,
            Some(_) => return Err(CoreError::InvalidFencing),
            None => {
                tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
                return Ok(());
            }
        }
        let now = ctx.authority_now();
        EntityStorage::save_on(&mut tx, &state, now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn commit(
        &self,
        ctx: &NodeContext,
        mutation: EntityMutation,
    ) -> Result<EntityCommit, CoreError> {
        mutation.entity.validate()?;
        let now = ctx.authority_now();
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut state = EntityStorage::ensure_on(&mut tx, &mutation.entity, now).await?;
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
        EntityStorage::save_on(&mut tx, &state, now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(EntityCommit {
            revision: state.revision,
            state: state.state,
        })
    }

    async fn read(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
    ) -> Result<Option<(JsonMap, i64)>, CoreError> {
        self.load(ctx, entity)
            .await
            .map(|state| state.map(|state| (state.state, state.revision)))
    }
}

#[async_trait]
impl EntityInboxPort for PostgresEntityInbox {
    async fn enqueue(
        &self,
        ctx: &NodeContext,
        mut command: EntityCommand,
    ) -> Result<CommandReceipt, CoreError> {
        command.validate()?;
        let now = ctx.authority_now();
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut state = EntityStorage::ensure_on(&mut tx, &command.entity, now).await?;
        EntityStorage::sync_outbox_on(&mut tx, &mut state).await?;
        if let Some(existing) = state.inbox.get(&command.command_id) {
            let receipt = EntityStorage::receipt(existing, true);
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(receipt);
        }
        let active_count = state
            .inbox
            .values()
            .filter(|item| !item.status.is_terminal())
            .count();
        if active_count >= DEFAULT_MAX_INBOX_ENTRIES {
            return Err(CoreError::InboxFull {
                max: DEFAULT_MAX_INBOX_ENTRIES,
            });
        }
        state.next_command_seq = state.next_command_seq.saturating_add(1);
        command.seq = state.next_command_seq;
        let receipt = EntityStorage::receipt(&command, false);
        state.inbox.insert(command.command_id.clone(), command);
        EntityStorage::save_on(&mut tx, &state, now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(receipt)
    }

    async fn lookup(
        &self,
        _ctx: &NodeContext,
        entity: &EntityRef,
        command_id: &str,
    ) -> Result<Option<CommandReceipt>, CoreError> {
        let mut connection = self
            .entities
            .storage
            .pool
            .acquire()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(EntityStorage::load_on(&mut connection, entity, false)
            .await?
            .and_then(|state| {
                state
                    .inbox
                    .get(command_id)
                    .map(|command| EntityStorage::receipt(command, true))
            }))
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
            .await
    }

    async fn next(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
        holder: &str,
        lease: Duration,
    ) -> Result<Option<LeasedCommand>, CoreError> {
        self.claim_inner(entity, None, holder, lease, ctx.authority_now())
            .await
    }

    async fn complete(
        &self,
        ctx: &NodeContext,
        completion: CommandCompletion,
    ) -> Result<StateCommit, CoreError> {
        let now = ctx.authority_now();
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut state = EntityStorage::load_on(&mut tx, &completion.mutation.entity, true)
            .await?
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: completion.command_id.clone(),
            })?;
        EntityStorage::sync_outbox_on(&mut tx, &mut state).await?;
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
                EntityStorage::expire_command(command, attempt, now);
            }
            if completion.release_lock {
                state.lock = None;
            }
            EntityStorage::save_on(&mut tx, &state, now).await?;
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Err(CoreError::InvalidCommand {
                reason: "entity command expired".into(),
            });
        }
        let command =
            state
                .inbox
                .get(&completion.command_id)
                .ok_or_else(|| CoreError::CommandNotFound {
                    identifier: completion.command_id.clone(),
                })?;
        if command.status.is_terminal() {
            return Err(CoreError::CommandAlreadyTerminal {
                identifier: completion.command_id,
            });
        }
        state.state.clone_from(&completion.mutation.state);
        state.revision = state.revision.saturating_add(1);
        let command = state.inbox.get_mut(&completion.command_id).ok_or_else(|| {
            CoreError::CommandNotFound {
                identifier: completion.command_id.clone(),
            }
        })?;
        command.status = CommandStatus::Succeeded {
            result: completion.result.clone(),
            revision: state.revision,
            completed_at: now,
        };
        let event = EntityCommandCompleted::new(command, state.revision, completion.result, now);
        let event_id = event.event_id.clone();
        let record = EntityCommandOutboxRecord::new(event);
        state
            .command_outbox
            .insert(event_id.clone(), record.clone());
        if completion.release_lock {
            state.lock = None;
        }
        EntityStorage::persist_outbox_record_on(&mut tx, &state.entity, &event_id, &record, now)
            .await?;
        EntityStorage::save_on(&mut tx, &state, now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(EntityStorage::state_commit(&state.entity, state.revision))
    }

    async fn fail(
        &self,
        ctx: &NodeContext,
        command_id: &str,
        error: ErrorEvent,
        retry: RetryDecision,
    ) -> Result<(), CoreError> {
        let now = ctx.authority_now();
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut state = EntityStorage::find_command_on(&mut tx, command_id)
            .await?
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
        EntityStorage::save_on(&mut tx, &state, now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn cancel(
        &self,
        ctx: &NodeContext,
        command_id: &str,
        reason: &str,
    ) -> Result<bool, CoreError> {
        let now = ctx.authority_now();
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut state = EntityStorage::find_command_on(&mut tx, command_id)
            .await?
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
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(false);
        }
        command.status = CommandStatus::Cancelled {
            reason: reason.into(),
            completed_at: now,
        };
        state.lock = None;
        EntityStorage::save_on(&mut tx, &state, now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(true)
    }

    async fn stats(&self, _ctx: &NodeContext, entity: &EntityRef) -> Result<InboxStats, CoreError> {
        let mut connection = self
            .entities
            .storage
            .pool
            .acquire()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let Some(mut state) = EntityStorage::load_on(&mut connection, entity, false).await? else {
            return Ok(InboxStats {
                capacity: DEFAULT_MAX_INBOX_ENTRIES,
                ..InboxStats::default()
            });
        };
        EntityStorage::sync_outbox_on(&mut connection, &mut state).await?;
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
impl EntityCommandOutboxPort for PostgresEntityCommandOutbox {
    async fn lease_outbox(
        &self,
        ctx: &NodeContext,
        consumer_id: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<LeasedEntityCommandEvent>, CoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let now = ctx.authority_now();
        let expires_at = EntityStorage::lease_until(now, lease);
        let limit = i64::try_from(limit.min(MAX_POSTGRES_ENTITY_OUTBOX_BATCH)).unwrap_or(i64::MAX);
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT event_id, organization_id, project_id, namespace, environment,
                    service, entity_key, record_json
             FROM flektor_entity_command_outbox
             WHERE record_json -> 'lease' IS NULL
                OR (record_json -> 'lease' ->> 'leaseExpiresAt')::timestamptz <= $1
             ORDER BY created_at, event_id
             LIMIT $2 FOR UPDATE SKIP LOCKED",
        )
        .bind(now)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let mut leased = Vec::with_capacity(rows.len());
        for row in rows {
            let event_id = row
                .try_get::<String, _>("event_id")
                .map_err(PostgresStorage::core_sqlx)?;
            let mut record = PostgresStorage::decode::<EntityCommandOutboxRecord>(
                row.try_get::<Json<Value>, _>("record_json")
                    .map_err(PostgresStorage::core_sqlx)?
                    .0,
            )?;
            record.next_delivery_token = record.next_delivery_token.saturating_add(1);
            let token = EntityOutboxDeliveryToken(record.next_delivery_token);
            record.lease = Some(EntityOutboxLease {
                consumer_id: consumer_id.to_owned(),
                delivery_token: token.clone(),
                lease_expires_at: expires_at,
            });
            let entity = EntityRef::new(
                row.try_get::<String, _>("organization_id")
                    .map_err(PostgresStorage::core_sqlx)?,
                row.try_get::<String, _>("project_id")
                    .map_err(PostgresStorage::core_sqlx)?,
                row.try_get::<String, _>("namespace")
                    .map_err(PostgresStorage::core_sqlx)?,
                row.try_get::<String, _>("environment")
                    .map_err(PostgresStorage::core_sqlx)?,
                row.try_get::<String, _>("service")
                    .map_err(PostgresStorage::core_sqlx)?,
                EntityKey::new(
                    row.try_get::<String, _>("entity_key")
                        .map_err(PostgresStorage::core_sqlx)?,
                )?,
            )?;
            sqlx::query(
                "UPDATE flektor_entity_command_outbox
                 SET record_json = $1, updated_at = $2 WHERE event_id = $3",
            )
            .bind(Json(PostgresStorage::encode(&record)?))
            .bind(now)
            .bind(&event_id)
            .execute(&mut *tx)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
            EntityStorage::persist_outbox_view_on(&mut tx, &entity, &event_id, Some(&record))
                .await?;
            leased.push(LeasedEntityCommandEvent {
                event: record.event,
                delivery_token: token,
                lease_expires_at: expires_at,
            });
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(leased)
    }

    async fn ack_outbox(
        &self,
        _ctx: &NodeContext,
        event_id: &str,
        delivery_token: EntityOutboxDeliveryToken,
    ) -> Result<(), CoreError> {
        let mut tx = self
            .entities
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let row = sqlx::query(
            "SELECT organization_id, project_id, namespace, environment, service,
                    entity_key, record_json
             FROM flektor_entity_command_outbox WHERE event_id = $1 FOR UPDATE",
        )
        .bind(event_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .ok_or_else(|| CoreError::CommandNotFound {
            identifier: event_id.into(),
        })?;
        let record = PostgresStorage::decode::<EntityCommandOutboxRecord>(
            row.try_get::<Json<Value>, _>("record_json")
                .map_err(PostgresStorage::core_sqlx)?
                .0,
        )?;
        if record.lease.as_ref().map(|lease| &lease.delivery_token) != Some(&delivery_token) {
            return Err(CoreError::InvalidFencing);
        }
        let entity = EntityRef::new(
            row.try_get::<String, _>("organization_id")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("project_id")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("namespace")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("environment")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("service")
                .map_err(PostgresStorage::core_sqlx)?,
            EntityKey::new(
                row.try_get::<String, _>("entity_key")
                    .map_err(PostgresStorage::core_sqlx)?,
            )?,
        )?;
        EntityStorage::persist_outbox_view_on(&mut tx, &entity, event_id, None).await?;
        EntityStorage::delete_outbox_record_on(&mut tx, event_id).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }
}
