use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{NodeContext, ProductScope};
use flektor_contracts::{
    domain::error::{CoreError, VirtualQueueError, VirtualQueueTransitionReason},
    domain::utils::Component,
    ports::VQueuePort,
    queue::{
        EnqueueReceipt, ItemStage, ItemStatus, ItemTransition, LeasedItem, QueueItem, VQueueId,
        VQueueStats, YieldReason,
    },
};
use serde_json::Value;
use sqlx::{Row, postgres::PgRow, types::Json};

use crate::storage_postgres_implementation::PostgresStorage;

pub const MAX_POSTGRES_ACTIVE_QUEUES: usize = 4096;

/// Persists virtual queue items, delivery leases, and queue pause state in PostgreSQL.
#[derive(Clone)]
pub struct PostgresVQueue {
    storage: PostgresStorage,
}

impl PostgresVQueue {
    /// Creates a virtual queue adapter that shares the execution authority's PostgreSQL pool.
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    fn scope(context: &NodeContext) -> Result<&ProductScope, CoreError> {
        context.execution.scope.validate()?;
        Ok(&context.execution.scope)
    }

    fn validate_queue(queue: &VQueueId) -> Result<(), CoreError> {
        Component::validate(queue.as_str(), "virtual queue id")
    }

    fn validate_item(item: &QueueItem) -> Result<(), CoreError> {
        item.job.validate()?;
        if item.schema_version != QueueItem::SCHEMA_VERSION
            || item.item_id.trim().is_empty()
            || item.item_id != item.job.invocation_id.as_ref()
            || item.key.item_id != item.item_id
        {
            return Err(CoreError::InvalidCommand {
                reason: "virtual queue item identity is invalid".into(),
            });
        }
        Self::validate_queue(&item.queue)?;
        if !matches!(item.stage, ItemStage::Inbox)
            || !matches!(item.status, ItemStatus::New | ItemStatus::Scheduled { .. })
        {
            return Err(CoreError::InvalidCommand {
                reason: "virtual queue item is not in an enqueueable state".into(),
            });
        }
        Ok(())
    }

    fn status_name(status: &ItemStatus) -> &'static str {
        match status {
            ItemStatus::New => "new",
            ItemStatus::Scheduled { .. } => "scheduled",
            ItemStatus::Started { .. } => "started",
            ItemStatus::BackingOff { .. } => "backing_off",
            ItemStatus::Yielded { .. } => "yielded",
            ItemStatus::Succeeded => "succeeded",
            ItemStatus::Failed { .. } => "failed",
            ItemStatus::Cancelled { .. } => "cancelled",
            ItemStatus::Killed { .. } => "killed",
        }
    }

    fn stage_name(stage: ItemStage) -> &'static str {
        match stage {
            ItemStage::Inbox => "inbox",
            ItemStage::Running => "running",
            ItemStage::Suspended => "suspended",
            ItemStage::Paused => "paused",
            ItemStage::Finished => "finished",
        }
    }

    fn count(row: &PgRow, column: &str) -> Result<u64, CoreError> {
        let count: i64 = row.try_get(column).map_err(PostgresStorage::core_sqlx)?;
        u64::try_from(count).map_err(|_| CoreError::Store {
            reason: "PostgreSQL virtual queue count is invalid".into(),
        })
    }

    fn request_digest(item: &QueueItem) -> Result<String, CoreError> {
        Ok(Component::fingerprint(&(
            item.item_id.as_str(),
            item.queue.as_str(),
            item.key.has_lock,
            &item.key.run_at,
            &item.job,
        ))?)
    }

    fn duplicate_receipt(row: &PgRow, item: &QueueItem) -> Result<EnqueueReceipt, CoreError> {
        let queue_id: String = row
            .try_get("queue_id")
            .map_err(PostgresStorage::core_sqlx)?;
        let sequence: i64 = row
            .try_get("sequence")
            .map_err(PostgresStorage::core_sqlx)?;
        let request_digest: String = row
            .try_get("request_digest")
            .map_err(PostgresStorage::core_sqlx)?;
        if queue_id != item.queue.as_str() || request_digest != Self::request_digest(item)? {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(EnqueueReceipt {
            item_id: item.item_id.clone(),
            queue: item.queue.clone(),
            seq: u64::try_from(sequence).map_err(|_| CoreError::ExecutionConflict)?,
            duplicate: true,
        })
    }

    fn update_item_for_transition(
        item: &mut QueueItem,
        transition: ItemTransition,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        if matches!(item.stage, ItemStage::Finished) {
            return Err(VirtualQueueError::InvalidTransition(
                VirtualQueueTransitionReason::FinishedItem,
            )
            .into());
        }
        item.lease_expires_at = None;
        match transition {
            ItemTransition::Start {
                holder,
                lease_expires_at,
            } => {
                Component::validate(&holder, "virtual queue lease holder")?;
                if lease_expires_at <= now {
                    return Err(CoreError::InvalidCommand {
                        reason: "virtual queue lease must be in the future".into(),
                    });
                }
                item.stage = ItemStage::Running;
                item.lease_expires_at = Some(lease_expires_at);
                item.status = ItemStatus::Started {
                    holder,
                    lease_expires_at,
                };
            }
            ItemTransition::Suspend { reason } => {
                item.stage = ItemStage::Suspended;
                item.status = ItemStatus::Yielded {
                    reason: YieldReason::Backpressure { kind: reason },
                };
            }
            ItemTransition::Backoff { attempt, next_at } => {
                if attempt < 0 {
                    return Err(CoreError::InvalidCommand {
                        reason: "virtual queue backoff attempt is invalid".into(),
                    });
                }
                item.key.run_at = next_at;
                item.stage = ItemStage::Inbox;
                item.status = ItemStatus::BackingOff { attempt, next_at };
            }
            ItemTransition::Yield { reason } => {
                item.stage = ItemStage::Inbox;
                item.status = ItemStatus::Yielded { reason };
            }
            ItemTransition::Resume => {
                item.stage = ItemStage::Inbox;
                item.status = if item.key.run_at > now {
                    ItemStatus::Scheduled {
                        run_at: item.key.run_at,
                    }
                } else {
                    ItemStatus::New
                };
            }
            ItemTransition::FinishSucceeded => {
                item.stage = ItemStage::Finished;
                item.status = ItemStatus::Succeeded;
            }
            ItemTransition::FinishFailed { error } => {
                item.stage = ItemStage::Finished;
                item.status = ItemStatus::Failed { error };
            }
            ItemTransition::Cancel { reason } => {
                item.stage = ItemStage::Finished;
                item.status = ItemStatus::Cancelled { reason };
            }
            ItemTransition::Kill { reason } => {
                item.stage = ItemStage::Finished;
                item.status = ItemStatus::Killed { reason };
            }
        }
        Ok(())
    }

    async fn persist_item(
        transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        scope: &ProductScope,
        item: &QueueItem,
        lease_token: Option<i64>,
        updated_at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let item_json = PostgresStorage::encode(item)?;
        let result = sqlx::query(
            "UPDATE flektor_vqueue_items
             SET has_lock = $1, run_at = $2, stage = $3, status = $4,
                 lease_expires_at = $5, lease_token = COALESCE($6, lease_token),
                 item_json = $7, updated_at = $8
             WHERE organization_id = $9 AND project_id = $10 AND environment = $11
               AND item_id = $12",
        )
        .bind(item.key.has_lock)
        .bind(item.key.run_at)
        .bind(Self::stage_name(item.stage))
        .bind(Self::status_name(&item.status))
        .bind(item.lease_expires_at)
        .bind(lease_token)
        .bind(Json(item_json))
        .bind(updated_at)
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&item.item_id)
        .execute(&mut **transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if result.rows_affected() != 1 {
            return Err(VirtualQueueError::ItemNotFound {
                item_id: item.item_id.clone(),
            }
            .into());
        }
        Ok(())
    }
}

#[async_trait]
impl VQueuePort for PostgresVQueue {
    async fn enqueue(
        &self,
        context: &NodeContext,
        mut item: QueueItem,
    ) -> Result<EnqueueReceipt, CoreError> {
        let scope = Self::scope(context)?;
        Self::validate_item(&item)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query(
            "INSERT INTO flektor_vqueues
                (organization_id, project_id, environment, queue_id, paused, next_sequence, updated_at)
             VALUES ($1, $2, $3, $4, FALSE, 0, $5)
             ON CONFLICT (organization_id, project_id, environment, queue_id) DO NOTHING",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(item.queue.as_str())
        .bind(context.now())
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;

        let existing = sqlx::query(
            "SELECT queue_id, sequence, request_digest
             FROM flektor_vqueue_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND item_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&item.item_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if let Some(row) = existing {
            let receipt = Self::duplicate_receipt(&row, &item)?;
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(receipt);
        }

        let sequence: i64 = sqlx::query_scalar(
            "UPDATE flektor_vqueues
             SET next_sequence = next_sequence + 1, updated_at = $5
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND queue_id = $4
             RETURNING next_sequence - 1",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(item.queue.as_str())
        .bind(context.now())
        .fetch_one(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        item.key.seq = u64::try_from(sequence).map_err(|_| CoreError::ExecutionConflict)?;
        let item_json = PostgresStorage::encode(&item)?;
        let inserted = sqlx::query(
            "INSERT INTO flektor_vqueue_items
                (organization_id, project_id, environment, queue_id, item_id, sequence, request_digest,
                 has_lock, run_at, enqueued_at, stage, status, lease_expires_at,
                 lease_token, item_json, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'inbox', $11, NULL, 0, $12, $13)
             ON CONFLICT (organization_id, project_id, environment, item_id) DO NOTHING",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(item.queue.as_str())
        .bind(&item.item_id)
        .bind(sequence)
        .bind(Self::request_digest(&item)?)
        .bind(item.key.has_lock)
        .bind(item.key.run_at)
        .bind(item.enqueued_at)
        .bind(Self::status_name(&item.status))
        .bind(Json(item_json))
        .bind(context.now())
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if inserted.rows_affected() == 0 {
            let row = sqlx::query(
                "SELECT queue_id, sequence, request_digest
                 FROM flektor_vqueue_items
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND item_id = $4",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(&item.item_id)
            .fetch_one(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
            let receipt = Self::duplicate_receipt(&row, &item)?;
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(receipt);
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(EnqueueReceipt {
            item_id: item.item_id,
            queue: item.queue,
            seq: u64::try_from(sequence).map_err(|_| CoreError::ExecutionConflict)?,
            duplicate: false,
        })
    }

    async fn next(
        &self,
        context: &NodeContext,
        queue: &VQueueId,
        holder: &str,
        lease: Duration,
    ) -> Result<Option<LeasedItem>, CoreError> {
        let scope = Self::scope(context)?;
        Self::validate_queue(queue)?;
        Component::validate(holder, "virtual queue lease holder")?;
        if lease.is_zero() {
            return Err(CoreError::InvalidCommand {
                reason: "virtual queue lease must be positive".into(),
            });
        }
        let now = context.now();
        let lease_expires_at = PostgresStorage::lease_expiry(now, lease)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let paused = sqlx::query_scalar::<_, bool>(
            "SELECT paused FROM flektor_vqueues
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND queue_id = $4
             FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(queue.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if paused.unwrap_or(true) {
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT lease_token, item_json
             FROM flektor_vqueue_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND queue_id = $4
               AND stage IN ('inbox', 'running') AND run_at <= $5
               AND (stage <> 'running' OR lease_expires_at IS NULL OR lease_expires_at <= $5)
             ORDER BY has_lock DESC, run_at, sequence, item_id COLLATE \"C\"
             LIMIT 1 FOR UPDATE SKIP LOCKED",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(queue.as_str())
        .bind(now)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let Some(row) = row else {
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        let lease_token: i64 = row
            .try_get("lease_token")
            .map_err(PostgresStorage::core_sqlx)?;
        let next_lease_token = lease_token
            .checked_add(1)
            .ok_or(CoreError::InvalidFencing)?;
        let item_json: Json<Value> = row
            .try_get("item_json")
            .map_err(PostgresStorage::core_sqlx)?;
        let mut item: QueueItem = PostgresStorage::decode(item_json.0)?;
        item.stage = ItemStage::Running;
        item.lease_expires_at = Some(lease_expires_at);
        item.status = ItemStatus::Started {
            holder: holder.to_owned(),
            lease_expires_at,
        };
        Self::persist_item(&mut transaction, scope, &item, Some(next_lease_token), now).await?;
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(Some(LeasedItem {
            item,
            holder: holder.to_owned(),
            lease_expires_at,
        }))
    }

    async fn transition(
        &self,
        context: &NodeContext,
        item_id: &str,
        transition: ItemTransition,
    ) -> Result<(), CoreError> {
        let scope = Self::scope(context)?;
        Component::validate(item_id, "virtual queue item id")?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let row = sqlx::query(
            "SELECT item_json FROM flektor_vqueue_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND item_id = $4
             FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(item_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let Some(row) = row else {
            return Err(VirtualQueueError::ItemNotFound {
                item_id: item_id.into(),
            }
            .into());
        };
        let item_json: Json<Value> = row
            .try_get("item_json")
            .map_err(PostgresStorage::core_sqlx)?;
        let mut item: QueueItem = PostgresStorage::decode(item_json.0)?;
        Self::update_item_for_transition(&mut item, transition, context.now())?;
        Self::persist_item(&mut transaction, scope, &item, None, context.now()).await?;
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)
    }

    async fn stats(
        &self,
        context: &NodeContext,
        queue: &VQueueId,
    ) -> Result<VQueueStats, CoreError> {
        let scope = Self::scope(context)?;
        Self::validate_queue(queue)?;
        let row = sqlx::query(
            "SELECT
                 COUNT(*) FILTER (WHERE stage = 'inbox') AS inbox,
                 COUNT(*) FILTER (WHERE stage = 'running') AS running,
                 COUNT(*) FILTER (WHERE stage = 'suspended') AS suspended,
                 COUNT(*) FILTER (WHERE stage = 'paused') AS paused,
                 COUNT(*) FILTER (WHERE stage = 'finished') AS finished,
                 MIN(enqueued_at) FILTER (WHERE stage <> 'finished') AS oldest_enqueued_at,
                 COALESCE((SELECT paused FROM flektor_vqueues
                           WHERE organization_id = $1 AND project_id = $2
                             AND environment = $3 AND queue_id = $4), FALSE) AS paused_queue
             FROM flektor_vqueue_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND queue_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(queue.as_str())
        .fetch_one(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(VQueueStats {
            inbox: Self::count(&row, "inbox")?,
            running: Self::count(&row, "running")?,
            suspended: Self::count(&row, "suspended")?,
            paused: Self::count(&row, "paused")?,
            finished: Self::count(&row, "finished")?,
            oldest_enqueued_at: row
                .try_get("oldest_enqueued_at")
                .map_err(PostgresStorage::core_sqlx)?,
            paused_queue: row
                .try_get("paused_queue")
                .map_err(PostgresStorage::core_sqlx)?,
        })
    }

    async fn active_queues(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<VQueueId>, CoreError> {
        let scope = Self::scope(context)?;
        if limit > MAX_POSTGRES_ACTIVE_QUEUES {
            return Err(CoreError::InvalidCommand {
                reason: "active virtual queue limit is too large".into(),
            });
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = i64::try_from(limit).map_err(|_| CoreError::InvalidCommand {
            reason: "active virtual queue limit is invalid".into(),
        })?;
        let rows = sqlx::query(
            "SELECT queues.queue_id
             FROM flektor_vqueues AS queues
             LEFT JOIN flektor_vqueue_items AS items
               ON items.organization_id = queues.organization_id
              AND items.project_id = queues.project_id
              AND items.environment = queues.environment
              AND items.queue_id = queues.queue_id
              AND items.stage IN ('inbox', 'running')
             WHERE queues.organization_id = $1 AND queues.project_id = $2
               AND queues.environment = $3
             GROUP BY queues.queue_id, queues.paused
             HAVING COUNT(*) FILTER (WHERE items.stage = 'running') > 0
                 OR (COUNT(*) FILTER (WHERE items.stage = 'inbox') > 0 AND NOT queues.paused)
             ORDER BY queues.queue_id COLLATE \"C\"
             LIMIT $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(limit)
        .fetch_all(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        rows.into_iter()
            .map(|row| {
                let queue_id: String = row
                    .try_get("queue_id")
                    .map_err(PostgresStorage::core_sqlx)?;
                VQueueId::new(queue_id)
            })
            .collect()
    }

    async fn set_paused(
        &self,
        context: &NodeContext,
        queue: &VQueueId,
        paused: bool,
    ) -> Result<(), CoreError> {
        let scope = Self::scope(context)?;
        Self::validate_queue(queue)?;
        sqlx::query(
            "INSERT INTO flektor_vqueues
                (organization_id, project_id, environment, queue_id, paused, next_sequence, updated_at)
             VALUES ($1, $2, $3, $4, $5, 0, $6)
             ON CONFLICT (organization_id, project_id, environment, queue_id)
             DO UPDATE SET paused = EXCLUDED.paused, updated_at = EXCLUDED.updated_at",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(queue.as_str())
        .bind(paused)
        .bind(context.now())
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};
    use flektor_contracts::domain::error::{
        CoreError, VirtualQueueError, VirtualQueueTransitionReason,
    };
    use flektor_contracts::queue::{ItemStage, ItemStatus, ItemTransition, QueueItem, YieldReason};

    use crate::storage_postgres_implementation::PostgresVQueue;

    fn item() -> QueueItem {
        let job = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "execution": {"executionId": "exec-1", "runId": "run-0"},
            "invocation_id": "inv-1",
            "namespace": "tenant",
            "environment": "prod",
            "generation": 1,
            "transition_id": "transition-1",
            "node": {"id": "step", "operation": "mapping"}
        }))
        .expect("job");
        QueueItem::new_at(job, DateTime::<Utc>::from_timestamp(100, 0).expect("time"))
    }

    #[test]
    fn resume_preserves_a_future_queue_deadline() {
        // Arrange
        let mut item = item();
        let now = DateTime::<Utc>::from_timestamp(100, 0).expect("time");
        let next_at = now + chrono::Duration::seconds(5);
        item.stage = ItemStage::Suspended;
        item.status = ItemStatus::Yielded {
            reason: YieldReason::LeaseLost,
        };
        item.key.run_at = next_at;

        // Act
        let result =
            PostgresVQueue::update_item_for_transition(&mut item, ItemTransition::Resume, now);

        // Assert
        assert!(result.is_ok());
        assert!(matches!(item.stage, ItemStage::Inbox));
        assert!(matches!(item.status, ItemStatus::Scheduled { run_at } if run_at == next_at));
    }

    #[test]
    fn finished_items_reject_further_transitions() {
        // Arrange
        let mut item = item();
        item.stage = ItemStage::Finished;
        item.status = ItemStatus::Succeeded;

        // Act
        let result = PostgresVQueue::update_item_for_transition(
            &mut item,
            ItemTransition::Resume,
            Utc::now(),
        );

        // Assert
        assert!(matches!(
            result,
            Err(CoreError::VirtualQueue(
                VirtualQueueError::InvalidTransition(VirtualQueueTransitionReason::FinishedItem)
            ))
        ));
    }
}
