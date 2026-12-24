//! PostgreSQL-backed worker placement records and bounded descriptor queries.

use crate::storage_postgres_implementation::PostgresModule;
use crate::storage_postgres_implementation::PostgresStorageError;
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{
    context::{NodeContext, SelectorFingerprint, WorkerDescriptor, WorkerSelector, WorkerState},
    error::CoreError,
};
use flektor_contracts::ports::{PlacementPort, StreamWorkerAdmission, WorkerHello};
use serde_json::Value;
use sqlx::postgres::PgRow as PostgresPgRow;
use sqlx::{PgConnection, Row, types::Json};
use std::time::Duration;

use crate::storage_postgres_implementation::PostgresStorage;

pub const MAX_POSTGRES_PLACEMENT_WORKERS: usize = 4_096;

#[derive(Clone)]
pub struct PostgresPlacement {
    storage: PostgresStorage,
}

impl PostgresPlacement {
    pub fn new(storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Deployments)?;
        Ok(Self { storage })
    }

    fn state_value(state: WorkerState) -> &'static str {
        match state {
            WorkerState::Active => "active",
            WorkerState::Draining => "draining",
            WorkerState::Unavailable => "unavailable",
            WorkerState::Stale => "stale",
        }
    }

    fn descriptor_from_row(row: &PostgresPgRow) -> Result<WorkerDescriptor, CoreError> {
        let value = row
            .try_get::<Json<Value>, _>("descriptor_json")
            .map_err(PostgresStorage::core_sqlx)?
            .0;
        PostgresStorage::decode(value)
    }

    async fn descriptor_on(
        connection: &mut PgConnection,
        worker_id: &str,
        for_update: bool,
    ) -> Result<Option<WorkerDescriptor>, CoreError> {
        let query = if for_update {
            "SELECT descriptor_json FROM flektor_worker_placements
             WHERE worker_id = $1 FOR UPDATE"
        } else {
            "SELECT descriptor_json FROM flektor_worker_placements WHERE worker_id = $1"
        };
        let row = sqlx::query(query)
            .bind(worker_id)
            .fetch_optional(connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| Self::descriptor_from_row(&row)).transpose()
    }

    async fn save_on(
        connection: &mut PgConnection,
        descriptor: &WorkerDescriptor,
    ) -> Result<(), CoreError> {
        let generation =
            i64::try_from(descriptor.generation).map_err(|_| CoreError::ExecutionConflict)?;
        let descriptor_json = Json(PostgresStorage::encode(descriptor)?);
        sqlx::query(
            "UPDATE flektor_worker_placements
             SET generation = $1, state = $2, last_observed_at = $3,
                 descriptor_json = $4, engine_instance_id = $5, engine_epoch = $6,
                 updated_at = clock_timestamp()
             WHERE worker_id = $7",
        )
        .bind(generation)
        .bind(Self::state_value(descriptor.state))
        .bind(descriptor.last_observed_at)
        .bind(descriptor_json)
        .bind(&descriptor.engine_instance_id)
        .bind(
            descriptor
                .engine_epoch
                .map(i64::try_from)
                .transpose()
                .map_err(|_| CoreError::InvalidFencing)?,
        )
        .bind(&descriptor.worker_id)
        .execute(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn membership_is_current(
        connection: &mut PgConnection,
        descriptor: &WorkerDescriptor,
        now: DateTime<Utc>,
    ) -> Result<bool, CoreError> {
        let (Some(engine_instance_id), Some(engine_epoch)) = (
            descriptor.engine_instance_id.as_deref(),
            descriptor.engine_epoch,
        ) else {
            return Ok(false);
        };
        sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_engine_membership
                 WHERE instance_id = $1 AND epoch = $2
                   AND state IN ('active', 'draining') AND expires_at > $3
             )",
        )
        .bind(engine_instance_id)
        .bind(i64::try_from(engine_epoch).map_err(|_| CoreError::InvalidFencing)?)
        .bind(now)
        .fetch_one(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)
    }
}

#[async_trait]
impl PlacementPort for PostgresPlacement {
    async fn register(
        &self,
        _context: &NodeContext,
        descriptor: WorkerDescriptor,
    ) -> Result<(), CoreError> {
        descriptor.validate()?;
        if descriptor.generation == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "worker generation must be positive".into(),
            });
        }
        if descriptor.engine_instance_id.is_none() || descriptor.engine_epoch.is_none() {
            return Err(CoreError::InvalidFencing);
        }
        let generation =
            i64::try_from(descriptor.generation).map_err(|_| CoreError::ExecutionConflict)?;
        let descriptor_json = Json(PostgresStorage::encode(&descriptor)?);
        let result = sqlx::query(
            "INSERT INTO flektor_worker_placements
             (worker_id, generation, state, last_observed_at, descriptor_json,
              engine_instance_id, engine_epoch, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, clock_timestamp())
             ON CONFLICT (worker_id) DO UPDATE
             SET generation = EXCLUDED.generation, state = EXCLUDED.state,
                 last_observed_at = EXCLUDED.last_observed_at,
                 descriptor_json = EXCLUDED.descriptor_json,
                 engine_instance_id = EXCLUDED.engine_instance_id,
                 engine_epoch = EXCLUDED.engine_epoch,
                 updated_at = clock_timestamp()
             WHERE flektor_worker_placements.generation <= EXCLUDED.generation",
        )
        .bind(&descriptor.worker_id)
        .bind(generation)
        .bind(Self::state_value(descriptor.state))
        .bind(descriptor.last_observed_at)
        .bind(descriptor_json)
        .bind(&descriptor.engine_instance_id)
        .bind(
            descriptor
                .engine_epoch
                .map(i64::try_from)
                .transpose()
                .map_err(|_| CoreError::InvalidFencing)?,
        )
        .execute(&self.storage.pool)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if result.rows_affected() != 1 {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(())
    }

    async fn observe(
        &self,
        _context: &NodeContext,
        worker_id: &str,
        at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut descriptor = Self::descriptor_on(&mut tx, worker_id, true)
            .await?
            .ok_or_else(|| CoreError::Store {
                reason: "worker placement is unavailable".into(),
            })?;
        descriptor.last_observed_at = at;
        if descriptor.state != WorkerState::Draining {
            descriptor.state = WorkerState::Active;
        }
        Self::save_on(&mut tx, &descriptor).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn observe_capacity(
        &self,
        _context: &NodeContext,
        worker_id: &str,
        available_slots: u32,
        active_leases: u32,
        draining: bool,
        at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut descriptor = Self::descriptor_on(&mut tx, worker_id, true)
            .await?
            .ok_or_else(|| CoreError::Store {
                reason: "worker placement is unavailable".into(),
            })?;
        descriptor.available_slots = available_slots;
        descriptor.active_leases = active_leases;
        descriptor.last_observed_at = at;
        descriptor.state = if draining {
            WorkerState::Draining
        } else {
            WorkerState::Active
        };
        Self::save_on(&mut tx, &descriptor).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn set_draining(
        &self,
        _context: &NodeContext,
        worker_id: &str,
        draining: bool,
    ) -> Result<(), CoreError> {
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut descriptor = Self::descriptor_on(&mut tx, worker_id, true)
            .await?
            .ok_or_else(|| CoreError::Store {
                reason: "worker placement is unavailable".into(),
            })?;
        if matches!(
            descriptor.state,
            WorkerState::Active | WorkerState::Draining
        ) {
            descriptor.state = if draining {
                WorkerState::Draining
            } else {
                WorkerState::Active
            };
        }
        Self::save_on(&mut tx, &descriptor).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn candidates(
        &self,
        context: &NodeContext,
        selector: &WorkerSelector,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        selector.validate()?;
        let mut connection = self
            .storage
            .pool
            .acquire()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT placement.descriptor_json FROM flektor_worker_placements AS placement
             JOIN flektor_engine_membership AS membership
               ON membership.instance_id = placement.engine_instance_id
              AND membership.epoch = placement.engine_epoch
             LEFT JOIN flektor_deployment_workers AS deployment_worker
               ON deployment_worker.worker_id = placement.worker_id
             LEFT JOIN flektor_deployment_builds AS deployment_build
               ON deployment_build.organization_id = deployment_worker.organization_id
              AND deployment_build.project_id = deployment_worker.project_id
              AND deployment_build.environment = deployment_worker.environment
              AND deployment_build.deployment_name = deployment_worker.deployment_name
              AND deployment_build.build_id = deployment_worker.build_id
             WHERE placement.state = 'active'
               AND membership.state IN ('active', 'draining')
               AND membership.expires_at > $1
               AND (deployment_worker.worker_id IS NULL OR deployment_build.state = 'ready')
             ORDER BY placement.worker_id LIMIT $2",
        )
        .bind(context.authority_now())
        .bind(i64::try_from(MAX_POSTGRES_PLACEMENT_WORKERS).unwrap_or(i64::MAX))
        .fetch_all(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        rows.into_iter()
            .map(|row| Self::descriptor_from_row(&row))
            .collect::<Result<Vec<_>, _>>()
            .map(|descriptors| {
                descriptors
                    .into_iter()
                    .filter(|descriptor| {
                        WorkerSelector::match_selector(selector, descriptor).matched
                    })
                    .collect()
            })
    }

    async fn descriptor(
        &self,
        context: &NodeContext,
        worker_id: &str,
    ) -> Result<Option<WorkerDescriptor>, CoreError> {
        let mut connection = self
            .storage
            .pool
            .acquire()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let Some(descriptor) = Self::descriptor_on(&mut connection, worker_id, false).await? else {
            return Ok(None);
        };
        if !Self::membership_is_current(&mut connection, &descriptor, context.authority_now())
            .await?
        {
            return Ok(None);
        }
        Ok(Some(descriptor))
    }

    async fn workers(&self, _context: &NodeContext) -> Result<Vec<WorkerDescriptor>, CoreError> {
        let rows = sqlx::query(
            "SELECT descriptor_json FROM flektor_worker_placements
             ORDER BY worker_id LIMIT $1",
        )
        .bind(i64::try_from(MAX_POSTGRES_PLACEMENT_WORKERS).unwrap_or(i64::MAX))
        .fetch_all(&self.storage.pool)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        rows.into_iter()
            .map(|row| Self::descriptor_from_row(&row))
            .collect()
    }

    async fn scan_stale(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
        threshold: Duration,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        let threshold =
            ChronoDuration::from_std(threshold).map_err(|_| CoreError::InvalidCommand {
                reason: "placement threshold is invalid".into(),
            })?;
        let cutoff =
            now.checked_sub_signed(threshold)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "placement threshold is invalid".into(),
                })?;
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT descriptor_json FROM flektor_worker_placements
             WHERE state IN ('active', 'draining') AND last_observed_at <= $1
             ORDER BY last_observed_at, worker_id LIMIT $2 FOR UPDATE",
        )
        .bind(cutoff)
        .bind(i64::try_from(MAX_POSTGRES_PLACEMENT_WORKERS).unwrap_or(i64::MAX))
        .fetch_all(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let mut stale = Vec::with_capacity(rows.len());
        for row in rows {
            let mut descriptor = Self::descriptor_from_row(&row)?;
            descriptor.state = WorkerState::Stale;
            descriptor.available_slots = 0;
            Self::save_on(&mut tx, &descriptor).await?;
            stale.push(descriptor);
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(stale)
    }

    async fn recover_stale(
        &self,
        _context: &NodeContext,
        worker_id: &str,
        expected_generation: u64,
        at: DateTime<Utc>,
    ) -> Result<WorkerDescriptor, CoreError> {
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut descriptor = Self::descriptor_on(&mut tx, worker_id, true)
            .await?
            .ok_or_else(|| CoreError::Store {
                reason: "worker placement is unavailable".into(),
            })?;
        if descriptor.generation != expected_generation || descriptor.state != WorkerState::Stale {
            return Err(CoreError::InvalidFencing);
        }
        descriptor.generation = descriptor
            .generation
            .checked_add(1)
            .ok_or(CoreError::ExecutionConflict)?;
        descriptor.state = WorkerState::Unavailable;
        descriptor.available_slots = 0;
        descriptor.last_observed_at = at;
        Self::save_on(&mut tx, &descriptor).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(descriptor)
    }

    async fn notify_on_compatible(
        &self,
        _context: &NodeContext,
        fingerprint: &SelectorFingerprint,
        selector: &WorkerSelector,
    ) -> Result<(), CoreError> {
        selector.validate()?;
        if selector.fingerprint() != *fingerprint {
            return Err(CoreError::InvalidCommand {
                reason: "placement selector fingerprint does not match".into(),
            });
        }
        sqlx::query("SELECT pg_notify('flektor_placement_compatible', $1)")
            .bind(fingerprint.as_str())
            .execute(&self.storage.pool)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn admit_stream_worker(
        &self,
        context: &NodeContext,
        hello: &WorkerHello,
        selector: &WorkerSelector,
        queue: &str,
    ) -> Result<Option<StreamWorkerAdmission>, CoreError> {
        let Some(descriptor) = self.descriptor(context, &hello.worker_id).await? else {
            return Ok(None);
        };
        hello.admit_against(selector, &descriptor, queue)
    }
}
