//! PostgreSQL-backed engine membership with monotonic epochs and expiring leases.

use crate::storage_postgres_implementation::PostgresModule;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::ports::{
    EngineActivation, EngineDescriptor, EngineDrainRequest, EngineHeartbeat, EngineLease,
    EngineMembershipConfig, EngineMembershipError, EngineMembershipPort, EngineMembershipQuery,
    EngineMembershipState, EngineRegistration, EngineTermination, ExpiredEngineLease,
    FLOW_CONTROL_BACKEND_MISMATCH, MAX_ENGINE_LIST_LIMIT,
};
use serde_json::Value;
use sqlx::postgres::PgRow as PostgresPgRow;
use sqlx::{PgConnection, Postgres, Row, Transaction, types::Json};
use std::fmt::Display;

use crate::storage_postgres_implementation::PostgresStorage;

const MEMBERSHIP_REGISTER_LOCK_ID: i64 = 0x464c_454b_4d45_4d42;
const FLOW_CONTROL_CAPABILITY_PREFIX: &str = "flow-control:";
const LIVE_MEMBERS: &str = "SELECT registration_json FROM flektor_engine_membership
     WHERE state IN ('starting', 'active', 'draining') AND expires_at > clock_timestamp()
       AND instance_id <> $1";

#[derive(Clone)]
pub struct PostgresMembership {
    storage: PostgresStorage,
    config: EngineMembershipConfig,
    flow_control_backend: Option<String>,
}

struct Member {
    registration: EngineRegistration,
    epoch: u64,
    revision: u64,
    state: EngineMembershipState,
    authority_now: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    drain_deadline: Option<DateTime<Utc>>,
    drain_idempotency_key: Option<String>,
    available_capacity: u32,
    in_flight: u32,
}

impl PostgresMembership {
    pub fn new(
        storage: PostgresStorage,
        config: EngineMembershipConfig,
    ) -> Result<Self, EngineMembershipError> {
        storage
            .require_module(PostgresModule::Cluster)
            .map_err(|error| EngineMembershipError::Validation(error.to_string()))?;
        config.validate()?;
        Ok(Self {
            storage,
            config,
            flow_control_backend: None,
        })
    }

    /// Records that `backend`, and not this storage, holds the flow-control admissions of the Host.
    ///
    /// Registration fails while a live member of the database uses a different one, because the
    /// two would count the same quota in different places.
    #[must_use]
    pub fn with_flow_control_backend(mut self, backend: impl Into<String>) -> Self {
        self.flow_control_backend = Some(backend.into());
        self
    }

    /// Fails when a live member counts flow-control quota somewhere else.
    ///
    /// A Host calls it before it serves. Registration repeats the check under its lock.
    pub async fn require_compatible_flow_control(&self) -> Result<(), EngineMembershipError> {
        let others: Vec<Json<EngineRegistration>> = sqlx::query_scalar(LIVE_MEMBERS)
            .bind("")
            .fetch_all(&self.storage.pool)
            .await
            .map_err(Self::unavailable)?;
        let own = self.flow_control_capability_name();
        Self::require_flow_control(own.as_deref(), &others)
    }

    fn flow_control_capability_name(&self) -> Option<String> {
        self.flow_control_backend
            .as_ref()
            .map(|backend| format!("{FLOW_CONTROL_CAPABILITY_PREFIX}{backend}"))
    }

    fn require_flow_control(
        own: Option<&str>,
        others: &[Json<EngineRegistration>],
    ) -> Result<(), EngineMembershipError> {
        if others
            .iter()
            .any(|Json(other)| Self::flow_control_capability(other) != own)
        {
            return Err(EngineMembershipError::Conflict(
                FLOW_CONTROL_BACKEND_MISMATCH.into(),
            ));
        }
        Ok(())
    }

    fn flow_control_capability(registration: &EngineRegistration) -> Option<&str> {
        registration
            .capabilities
            .iter()
            .find(|capability| capability.starts_with(FLOW_CONTROL_CAPABILITY_PREFIX))
            .map(String::as_str)
    }

    /// The caller holds the registration lock, so two Hosts cannot both pass.
    async fn require_same_flow_control_backend(
        connection: &mut PgConnection,
        registration: &EngineRegistration,
    ) -> Result<(), EngineMembershipError> {
        let others: Vec<Json<EngineRegistration>> = sqlx::query_scalar(LIVE_MEMBERS)
            .bind(&registration.instance_id)
            .fetch_all(connection)
            .await
            .map_err(Self::unavailable)?;
        Self::require_flow_control(Self::flow_control_capability(registration), &others)
    }

    fn unavailable(error: impl Display) -> EngineMembershipError {
        let _ = error;
        EngineMembershipError::Unavailable
    }

    async fn database_now(
        connection: &mut PgConnection,
    ) -> Result<DateTime<Utc>, EngineMembershipError> {
        sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(connection)
            .await
            .map_err(Self::unavailable)
    }

    fn epoch(value: i64) -> Result<u64, EngineMembershipError> {
        value
            .try_into()
            .map_err(|_| Self::unavailable("invalid epoch"))
    }

    fn revision(value: i64) -> Result<u64, EngineMembershipError> {
        value
            .try_into()
            .map_err(|_| Self::unavailable("invalid revision"))
    }

    fn capacity(value: i32) -> Result<u32, EngineMembershipError> {
        value
            .try_into()
            .map_err(|_| Self::unavailable("invalid capacity"))
    }

    fn state_value(state: &EngineMembershipState) -> &'static str {
        match state {
            EngineMembershipState::Starting => "starting",
            EngineMembershipState::Active => "active",
            EngineMembershipState::Draining => "draining",
            EngineMembershipState::Terminated => "terminated",
            EngineMembershipState::Stale => "stale",
        }
    }

    fn state_from_value(value: &str) -> Result<EngineMembershipState, EngineMembershipError> {
        match value {
            "starting" => Ok(EngineMembershipState::Starting),
            "active" => Ok(EngineMembershipState::Active),
            "draining" => Ok(EngineMembershipState::Draining),
            "terminated" => Ok(EngineMembershipState::Terminated),
            "stale" => Ok(EngineMembershipState::Stale),
            _ => Err(Self::unavailable("invalid membership state")),
        }
    }

    async fn member_on(
        connection: &mut PgConnection,
        instance_id: &str,
        for_update: bool,
    ) -> Result<Option<Member>, EngineMembershipError> {
        let query = if for_update {
            "SELECT registration_json, epoch, revision, state, authority_now, expires_at,
                    drain_deadline, drain_idempotency_key, available_capacity, in_flight
             FROM flektor_engine_membership WHERE instance_id = $1 FOR UPDATE"
        } else {
            "SELECT registration_json, epoch, revision, state, authority_now, expires_at,
                    drain_deadline, drain_idempotency_key, available_capacity, in_flight
             FROM flektor_engine_membership WHERE instance_id = $1"
        };
        let row = sqlx::query(query)
            .bind(instance_id)
            .fetch_optional(connection)
            .await
            .map_err(Self::unavailable)?;
        row.map(|row| Self::member_from_row(&row)).transpose()
    }

    fn member_from_row(row: &PostgresPgRow) -> Result<Member, EngineMembershipError> {
        let registration = row
            .try_get::<Json<Value>, _>("registration_json")
            .map_err(Self::unavailable)?
            .0;
        Ok(Member {
            registration: serde_json::from_value(registration).map_err(Self::unavailable)?,
            epoch: Self::epoch(row.try_get("epoch").map_err(Self::unavailable)?)?,
            revision: Self::revision(row.try_get("revision").map_err(Self::unavailable)?)?,
            state: Self::state_from_value(
                &row.try_get::<String, _>("state")
                    .map_err(Self::unavailable)?,
            )?,
            authority_now: row.try_get("authority_now").map_err(Self::unavailable)?,
            expires_at: row.try_get("expires_at").map_err(Self::unavailable)?,
            drain_deadline: row.try_get("drain_deadline").map_err(Self::unavailable)?,
            drain_idempotency_key: row
                .try_get("drain_idempotency_key")
                .map_err(Self::unavailable)?,
            available_capacity: Self::capacity(
                row.try_get("available_capacity")
                    .map_err(Self::unavailable)?,
            )?,
            in_flight: Self::capacity(row.try_get("in_flight").map_err(Self::unavailable)?)?,
        })
    }

    async fn expire_on(
        connection: &mut PgConnection,
        now: DateTime<Utc>,
    ) -> Result<(), EngineMembershipError> {
        sqlx::query(
            "UPDATE flektor_engine_membership
             SET state = 'stale', authority_now = $1, revision = revision + 1
             WHERE state IN ('starting', 'active', 'draining') AND expires_at <= $1",
        )
        .bind(now)
        .execute(connection)
        .await
        .map_err(Self::unavailable)?;
        Ok(())
    }

    fn lease_for(member: &Member) -> EngineLease {
        EngineLease {
            cluster_id: member.registration.cluster_id.clone(),
            instance_id: member.registration.instance_id.clone(),
            epoch: member.epoch,
            revision: member.revision,
            state: member.state.clone(),
            authority_now: member.authority_now,
            expires_at: member.expires_at,
            drain_deadline: member.drain_deadline,
        }
    }

    fn descriptor_for(member: Member) -> EngineDescriptor {
        EngineDescriptor {
            registration: member.registration,
            epoch: member.epoch,
            revision: member.revision,
            state: member.state,
            authority_now: member.authority_now,
            expires_at: member.expires_at,
            drain_deadline: member.drain_deadline,
            available_capacity: member.available_capacity,
            in_flight: member.in_flight,
        }
    }

    fn checked_counter(value: u64) -> Result<i64, EngineMembershipError> {
        i64::try_from(value).map_err(|_| Self::unavailable("membership counter overflow"))
    }

    async fn next_epoch_on(connection: &mut PgConnection) -> Result<u64, EngineMembershipError> {
        let epoch = sqlx::query_scalar::<_, i64>(
            "UPDATE flektor_engine_membership_epoch
             SET next_epoch = next_epoch + 1 WHERE singleton = TRUE
             RETURNING next_epoch - 1",
        )
        .fetch_one(connection)
        .await
        .map_err(Self::unavailable)?;
        Self::epoch(epoch)
    }

    fn expires_at(&self, now: DateTime<Utc>) -> Result<DateTime<Utc>, EngineMembershipError> {
        now.checked_add_signed(self.config.lease())
            .ok_or_else(|| Self::unavailable("membership lease overflow"))
    }

    fn refresh_lease(
        &self,
        member: &mut Member,
        now: DateTime<Utc>,
    ) -> Result<EngineLease, EngineMembershipError> {
        member.authority_now = now;
        member.expires_at = self.expires_at(now)?;
        member.revision = member.revision.saturating_add(1);
        Ok(Self::lease_for(member))
    }

    async fn update_member(
        connection: &mut PgConnection,
        member: &Member,
    ) -> Result<(), EngineMembershipError> {
        let registration = serde_json::to_value(&member.registration).map_err(Self::unavailable)?;
        sqlx::query(
            "UPDATE flektor_engine_membership
             SET registration_json = $1, cluster_id = $2, epoch = $3, revision = $4,
                 state = $5, authority_now = $6, expires_at = $7, drain_deadline = $8,
                 drain_idempotency_key = $9, available_capacity = $10, in_flight = $11
             WHERE instance_id = $12",
        )
        .bind(Json(registration))
        .bind(&member.registration.cluster_id)
        .bind(Self::checked_counter(member.epoch)?)
        .bind(Self::checked_counter(member.revision)?)
        .bind(Self::state_value(&member.state))
        .bind(member.authority_now)
        .bind(member.expires_at)
        .bind(member.drain_deadline)
        .bind(&member.drain_idempotency_key)
        .bind(i32::try_from(member.available_capacity).map_err(Self::unavailable)?)
        .bind(i32::try_from(member.in_flight).map_err(Self::unavailable)?)
        .bind(&member.registration.instance_id)
        .execute(connection)
        .await
        .map_err(Self::unavailable)?;
        Ok(())
    }

    fn current<'a>(
        member: &'a mut Member,
        instance_id: &str,
        epoch: u64,
        expected_revision: Option<u64>,
    ) -> Result<&'a mut Member, EngineMembershipError> {
        if member.registration.instance_id != instance_id
            || member.epoch != epoch
            || member.state == EngineMembershipState::Stale
        {
            return Err(EngineMembershipError::StaleEpoch);
        }
        if expected_revision.is_some_and(|revision| revision != member.revision) {
            return Err(EngineMembershipError::Conflict(
                "engine membership revision changed".into(),
            ));
        }
        Ok(member)
    }

    async fn commit(transaction: Transaction<'_, Postgres>) -> Result<(), EngineMembershipError> {
        transaction.commit().await.map_err(Self::unavailable)
    }
}

#[async_trait]
impl EngineMembershipPort for PostgresMembership {
    async fn register(
        &self,
        _context: &NodeContext,
        mut registration: EngineRegistration,
    ) -> Result<EngineLease, EngineMembershipError> {
        registration
            .capabilities
            .extend(self.flow_control_capability_name());
        registration.validate()?;
        let mut tx = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        let now = Self::database_now(&mut tx).await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(MEMBERSHIP_REGISTER_LOCK_ID)
            .execute(&mut *tx)
            .await
            .map_err(Self::unavailable)?;
        Self::expire_on(&mut tx, now).await?;
        Self::require_same_flow_control_backend(&mut tx, &registration).await?;
        if let Some(member) = Self::member_on(&mut tx, &registration.instance_id, true).await? {
            if member.registration != registration {
                return Err(EngineMembershipError::Conflict(
                    "engine instance_id is already registered with different data".into(),
                ));
            }
            if member.state == EngineMembershipState::Stale {
                let mut member = member;
                member.epoch = Self::next_epoch_on(&mut tx).await?;
                member.revision = member.revision.saturating_add(1);
                member.state = EngineMembershipState::Starting;
                member.authority_now = now;
                member.expires_at = self.expires_at(now)?;
                member.drain_deadline = None;
                member.drain_idempotency_key = None;
                member.available_capacity = registration.claim_capacity;
                member.in_flight = 0;
                Self::update_member(&mut tx, &member).await?;
                let lease = Self::lease_for(&member);
                Self::commit(tx).await?;
                return Ok(lease);
            }
            let lease = Self::lease_for(&member);
            Self::commit(tx).await?;
            return Ok(lease);
        }
        let epoch = Self::next_epoch_on(&mut tx).await?;
        let member = Member {
            registration: registration.clone(),
            epoch,
            revision: 1,
            state: EngineMembershipState::Starting,
            authority_now: now,
            expires_at: self.expires_at(now)?,
            drain_deadline: None,
            drain_idempotency_key: None,
            available_capacity: registration.claim_capacity,
            in_flight: 0,
        };
        let registration_json = serde_json::to_value(&registration).map_err(Self::unavailable)?;
        sqlx::query(
            "INSERT INTO flektor_engine_membership
             (instance_id, cluster_id, registration_json, epoch, revision, state, authority_now,
              expires_at, drain_deadline, drain_idempotency_key, available_capacity, in_flight)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL, $9, $10)",
        )
        .bind(&registration.instance_id)
        .bind(&registration.cluster_id)
        .bind(Json(registration_json))
        .bind(Self::checked_counter(member.epoch)?)
        .bind(Self::checked_counter(member.revision)?)
        .bind(Self::state_value(&member.state))
        .bind(member.authority_now)
        .bind(member.expires_at)
        .bind(i32::try_from(member.available_capacity).map_err(Self::unavailable)?)
        .bind(0_i32)
        .execute(&mut *tx)
        .await
        .map_err(Self::unavailable)?;
        let lease = Self::lease_for(&member);
        Self::commit(tx).await?;
        Ok(lease)
    }

    async fn activate(
        &self,
        _context: &NodeContext,
        activation: EngineActivation,
    ) -> Result<EngineLease, EngineMembershipError> {
        let mut tx = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        let now = Self::database_now(&mut tx).await?;
        Self::expire_on(&mut tx, now).await?;
        let mut member = Self::member_on(&mut tx, &activation.instance_id, true)
            .await?
            .ok_or(EngineMembershipError::StaleEpoch)?;
        let member = Self::current(
            &mut member,
            &activation.instance_id,
            activation.epoch,
            Some(activation.expected_revision),
        )?;
        if member.state != EngineMembershipState::Starting {
            return Err(EngineMembershipError::Conflict(
                "only a starting engine can be activated".into(),
            ));
        }
        member.state = EngineMembershipState::Active;
        let lease = self.refresh_lease(member, now)?;
        Self::update_member(&mut tx, member).await?;
        Self::commit(tx).await?;
        Ok(lease)
    }

    async fn heartbeat(
        &self,
        _context: &NodeContext,
        heartbeat: EngineHeartbeat,
    ) -> Result<EngineLease, EngineMembershipError> {
        let mut tx = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        let now = Self::database_now(&mut tx).await?;
        Self::expire_on(&mut tx, now).await?;
        let mut member = Self::member_on(&mut tx, &heartbeat.instance_id, true)
            .await?
            .ok_or(EngineMembershipError::StaleEpoch)?;
        let member = Self::current(&mut member, &heartbeat.instance_id, heartbeat.epoch, None)?;
        if matches!(
            member.state,
            EngineMembershipState::Terminated | EngineMembershipState::Stale
        ) {
            return Err(EngineMembershipError::StaleEpoch);
        }
        member.available_capacity = heartbeat.available_capacity;
        member.in_flight = heartbeat.in_flight;
        let lease = self.refresh_lease(member, now)?;
        Self::update_member(&mut tx, member).await?;
        Self::commit(tx).await?;
        Ok(lease)
    }

    async fn begin_drain(
        &self,
        _context: &NodeContext,
        request: EngineDrainRequest,
    ) -> Result<EngineLease, EngineMembershipError> {
        if request.idempotency_key.trim().is_empty() {
            return Err(EngineMembershipError::Validation(
                "engine drain requires an idempotency key".into(),
            ));
        }
        let mut tx = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        let now = Self::database_now(&mut tx).await?;
        Self::expire_on(&mut tx, now).await?;
        let mut member = Self::member_on(&mut tx, &request.instance_id, true)
            .await?
            .ok_or(EngineMembershipError::StaleEpoch)?;
        if member.epoch != request.epoch || member.state == EngineMembershipState::Stale {
            return Err(EngineMembershipError::StaleEpoch);
        }
        if member.state == EngineMembershipState::Draining {
            if member.drain_idempotency_key.as_deref() == Some(request.idempotency_key.as_str()) {
                if let Some(deadline) = request.deadline_at {
                    let requested = deadline.max(now);
                    if member
                        .drain_deadline
                        .is_some_and(|current| requested < current)
                    {
                        member.drain_deadline = Some(requested);
                        member.revision = member.revision.saturating_add(1);
                        Self::update_member(&mut tx, &member).await?;
                    }
                }
                let lease = Self::lease_for(&member);
                Self::commit(tx).await?;
                return Ok(lease);
            }
            return Err(EngineMembershipError::Conflict(
                "engine is already draining".into(),
            ));
        }
        if member.revision != request.expected_revision {
            return Err(EngineMembershipError::Conflict(
                "engine membership revision changed".into(),
            ));
        }
        if member.state != EngineMembershipState::Active {
            return Err(EngineMembershipError::Conflict(
                "only an active engine can begin draining".into(),
            ));
        }
        member.state = EngineMembershipState::Draining;
        member.drain_deadline = Some(
            request
                .deadline_at
                .unwrap_or_else(|| now + self.config.drain())
                .max(now),
        );
        member.drain_idempotency_key = Some(request.idempotency_key);
        let lease = self.refresh_lease(&mut member, now)?;
        Self::update_member(&mut tx, &member).await?;
        Self::commit(tx).await?;
        Ok(lease)
    }

    async fn terminate(
        &self,
        _context: &NodeContext,
        termination: EngineTermination,
    ) -> Result<EngineLease, EngineMembershipError> {
        let mut tx = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        let now = Self::database_now(&mut tx).await?;
        Self::expire_on(&mut tx, now).await?;
        let mut member = Self::member_on(&mut tx, &termination.instance_id, true)
            .await?
            .ok_or(EngineMembershipError::StaleEpoch)?;
        let member = Self::current(
            &mut member,
            &termination.instance_id,
            termination.epoch,
            Some(termination.expected_revision),
        )?;
        if member.state != EngineMembershipState::Terminated {
            member.state = EngineMembershipState::Terminated;
            member.authority_now = now;
            member.expires_at = now;
            member.revision = member.revision.saturating_add(1);
            Self::update_member(&mut tx, member).await?;
        }
        let lease = Self::lease_for(member);
        Self::commit(tx).await?;
        Ok(lease)
    }

    async fn list(
        &self,
        _context: &NodeContext,
        query: EngineMembershipQuery,
    ) -> Result<Vec<EngineDescriptor>, EngineMembershipError> {
        if query.limit == 0 || query.limit > MAX_ENGINE_LIST_LIMIT {
            return Err(EngineMembershipError::Validation(format!(
                "engine membership list limit must be between 1 and {MAX_ENGINE_LIST_LIMIT}"
            )));
        }
        let mut tx = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        let now = Self::database_now(&mut tx).await?;
        Self::expire_on(&mut tx, now).await?;
        let rows = sqlx::query(
            "SELECT registration_json, epoch, revision, state, authority_now, expires_at,
                    drain_deadline, drain_idempotency_key, available_capacity, in_flight
             FROM flektor_engine_membership
             WHERE ($1::text IS NULL OR cluster_id = $1)
             ORDER BY instance_id LIMIT $2",
        )
        .bind(query.cluster_id.as_deref())
        .bind(i64::try_from(MAX_ENGINE_LIST_LIMIT).unwrap_or(i64::MAX))
        .fetch_all(&mut *tx)
        .await
        .map_err(Self::unavailable)?;
        let members = rows
            .into_iter()
            .map(|row| Self::member_from_row(&row))
            .collect::<Result<Vec<_>, _>>()?;
        let descriptors = members
            .into_iter()
            .filter(|member| query.states.is_empty() || query.states.contains(&member.state))
            .take(query.limit)
            .map(Self::descriptor_for)
            .collect();
        Self::commit(tx).await?;
        Ok(descriptors)
    }

    async fn recover_stale(
        &self,
        _context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<ExpiredEngineLease>, EngineMembershipError> {
        if limit == 0 || limit > MAX_ENGINE_LIST_LIMIT {
            return Err(EngineMembershipError::Validation(format!(
                "engine recovery limit must be between 1 and {MAX_ENGINE_LIST_LIMIT}"
            )));
        }
        let mut tx = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        let now = Self::database_now(&mut tx).await?;
        let expired = sqlx::query(
            "WITH expired AS (
                 SELECT instance_id, epoch, expires_at
                 FROM flektor_engine_membership
                 WHERE state IN ('starting', 'active', 'draining') AND expires_at <= $1
                 ORDER BY expires_at
                 LIMIT $2
                 FOR UPDATE SKIP LOCKED
             )
             UPDATE flektor_engine_membership AS membership
             SET state = 'stale', authority_now = $1, revision = membership.revision + 1
             FROM expired
             WHERE membership.instance_id = expired.instance_id
             RETURNING membership.instance_id, membership.epoch, expired.expires_at",
        )
        .bind(now)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&mut *tx)
        .await
        .map_err(Self::unavailable)?;
        let expired = expired
            .into_iter()
            .map(|row| {
                Ok(ExpiredEngineLease {
                    instance_id: row.try_get("instance_id").map_err(Self::unavailable)?,
                    epoch: Self::epoch(row.try_get("epoch").map_err(Self::unavailable)?)?,
                    expired_at: row.try_get("expires_at").map_err(Self::unavailable)?,
                })
            })
            .collect::<Result<Vec<_>, EngineMembershipError>>()?;
        Self::commit(tx).await?;
        Ok(expired)
    }
}
