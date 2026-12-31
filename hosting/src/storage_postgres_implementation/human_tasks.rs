//! PostgreSQL persistence for human-task records and their idempotent decisions.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::storage_postgres_implementation::PostgresModule;
use crate::storage_postgres_implementation::PostgresStorageError;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
    state::{
        DEFAULT_MAX_HUMAN_TASKS, HumanTaskCompletion, HumanTaskReceipt, HumanTaskRef,
        HumanTaskSpec, HumanTaskView,
    },
};
use flektor_contracts::ports::{HumanTaskPort, ResourceLifecycle};
use flektor_contracts::telemetry::Metrics;
use serde_json::Value;
use sqlx::{PgConnection, Postgres, QueryBuilder, Row, types::Json};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval};

use crate::storage_postgres_implementation::PostgresStorage;
use crate::storage_postgres_implementation::query_keys::BindKeys;

pub const MAX_POSTGRES_HUMAN_TASKS: usize = 4_096;
const EXPIRY_BATCH: i64 = 256;
const EXPIRY_PERIOD: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub struct PostgresHumanTaskStore {
    storage: PostgresStorage,
}

impl PostgresHumanTaskStore {
    pub fn new(storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::HumanTasks)?;
        Ok(Self { storage })
    }

    /// Returns the Host resource that expires tasks whose deadline passed, once a second.
    #[must_use]
    pub fn expiry_resource(&self) -> Arc<dyn ResourceLifecycle> {
        Arc::new(PostgresHumanTaskExpiry {
            store: self.clone(),
            task: Mutex::new(None),
        })
    }

    /// Marks awaiting tasks with a deadline at or before `now` as expired.
    pub async fn expire_overdue(&self, now: DateTime<Utc>) -> Result<u64, CoreError> {
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT organization_id, project_id, environment, task_json
             FROM flektor_human_tasks
             WHERE state = 'awaiting' AND deadline_at <= $1
             ORDER BY deadline_at
             LIMIT $2
             FOR UPDATE SKIP LOCKED",
        )
        .bind(now)
        .bind(EXPIRY_BATCH)
        .fetch_all(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let mut expired = Vec::with_capacity(rows.len());
        for row in rows {
            let column = |name| {
                row.try_get::<String, _>(name)
                    .map_err(PostgresStorage::core_sqlx)
            };
            let scope = ProductScope {
                organization_id: column("organization_id")?,
                project_id: column("project_id")?,
                environment: column("environment")?,
            };
            let value = row
                .try_get::<Json<Value>, _>("task_json")
                .map_err(PostgresStorage::core_sqlx)?
                .0;
            let mut task: HumanTaskRef = PostgresStorage::decode(value)?;
            let receipt = task.expire(now)?;
            Self::save_on(&mut tx, &scope, &task, now).await?;
            expired.push((task, receipt));
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        for (task, receipt) in &expired {
            Metrics::human_task_settled(task, receipt, now);
        }
        Ok(expired.len() as u64)
    }

    async fn load_on(
        connection: &mut PgConnection,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        for_update: bool,
    ) -> Result<Option<HumanTaskRef>, CoreError> {
        let mut query = QueryBuilder::<Postgres>::new(
            "SELECT task_json FROM flektor_human_tasks
             WHERE organization_id = ",
        );
        query
            .push_bind(&context.execution.scope.organization_id)
            .push(" AND project_id = ")
            .push_bind(&context.execution.scope.project_id)
            .push(" AND environment = ")
            .push_bind(&context.execution.scope.environment)
            .push(" AND execution_id = ")
            .push_bind(execution.execution_id.as_str())
            .push(" AND run_id = ")
            .push_bind(execution.run_id.as_str())
            .push(" AND task_id = ")
            .push_bind(task_id);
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
                .try_get::<Json<Value>, _>("task_json")
                .map_err(PostgresStorage::core_sqlx)?
                .0;
            PostgresStorage::decode(value)
        })
        .transpose()
    }

    async fn save_on(
        connection: &mut PgConnection,
        scope: &ProductScope,
        task: &HumanTaskRef,
        updated_at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let task_json = Json(PostgresStorage::encode(task)?);
        let assignee_json = task
            .spec
            .assignee
            .as_ref()
            .map(PostgresStorage::encode)
            .transpose()?
            .map(Json);
        sqlx::query(
            "UPDATE flektor_human_tasks
             SET node_id = $1, state = $2, assignee_json = $3, created_at = $4,
                 deadline_at = $5, task_json = $6, updated_at = $7
             WHERE organization_id = $8 AND project_id = $9 AND environment = $10
               AND execution_id = $11 AND run_id = $12 AND task_id = $13",
        )
        .bind(&task.node_id)
        .bind(task.state.as_str())
        .bind(assignee_json)
        .bind(task.created_at)
        .bind(task.deadline_at)
        .bind(task_json)
        .bind(updated_at)
        .bind_scope(scope)
        .bind_execution(&task.execution)
        .bind(&task.task_id)
        .execute(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn update_task<F>(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        transition: F,
    ) -> Result<HumanTaskReceipt, CoreError>
    where
        F: FnOnce(&mut HumanTaskRef, DateTime<Utc>) -> Result<HumanTaskReceipt, CoreError>,
    {
        let now = context.now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut task = Self::load_on(&mut tx, context, execution, task_id, true)
            .await?
            .ok_or(CoreError::HumanTaskNotFound)?;
        let receipt = transition(&mut task, now)?;
        Self::save_on(&mut tx, &context.execution.scope, &task, now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Metrics::human_task_settled(&task, &receipt, now);
        Ok(receipt)
    }
}

struct PostgresHumanTaskExpiry {
    store: PostgresHumanTaskStore,
    task: Mutex<Option<JoinHandle<()>>>,
}

#[async_trait]
impl ResourceLifecycle for PostgresHumanTaskExpiry {
    fn start(&self) -> Result<(), CoreError> {
        let mut task = self.task.lock().map_err(|_| CoreError::ExecutionConflict)?;
        if task.is_none() {
            let store = self.store.clone();
            *task = Some(tokio::spawn(async move {
                let mut ticks = interval(EXPIRY_PERIOD);
                ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
                loop {
                    ticks.tick().await;
                    if store.expire_overdue(Utc::now()).await.is_err() {
                        tracing::warn!("human task expiry failed; retrying later");
                    }
                }
            }));
        }
        Ok(())
    }

    fn name(&self) -> &str {
        "human_task_expiry"
    }

    fn quiesce(&self) {
        // Each sweep is one transaction, so stopping it rolls back without losing work.
        if let Ok(mut task) = self.task.lock()
            && let Some(task) = task.take()
        {
            task.abort();
        }
    }
}

#[async_trait]
impl HumanTaskPort for PostgresHumanTaskStore {
    async fn create_task(
        &self,
        context: &NodeContext,
        execution: ExecutionRef,
        node_id: &str,
        spec: &HumanTaskSpec,
    ) -> Result<HumanTaskRef, CoreError> {
        let now = context.now();
        let task = HumanTaskRef::new(execution.clone(), node_id, spec, now)?;
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let execution_exists = sqlx::query_scalar::<_, String>(
            "SELECT execution_id FROM flektor_executions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5
             FOR UPDATE",
        )
        .bind_scope(&context.execution.scope)
        .bind_execution(&execution)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if execution_exists.is_none() {
            return Err(CoreError::ExecutionNotFound);
        }
        if let Some(existing) =
            Self::load_on(&mut tx, context, &execution, &spec.task_id, true).await?
        {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(existing);
        }
        let active_count = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM flektor_human_tasks
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND state = 'awaiting'",
        )
        .bind_scope(&context.execution.scope)
        .bind_execution(&execution)
        .fetch_one(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if active_count >= i64::try_from(DEFAULT_MAX_HUMAN_TASKS).unwrap_or(i64::MAX) {
            return Err(CoreError::HumanTaskLimitExceeded {
                max: DEFAULT_MAX_HUMAN_TASKS,
            });
        }
        let task_json = Json(PostgresStorage::encode(&task)?);
        let assignee_json = spec
            .assignee
            .as_ref()
            .map(PostgresStorage::encode)
            .transpose()?
            .map(Json);
        sqlx::query(
            "INSERT INTO flektor_human_tasks
             (organization_id, project_id, environment, execution_id, run_id, task_id, node_id,
              state, assignee_json, created_at, deadline_at, task_json, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $10)",
        )
        .bind_scope(&context.execution.scope)
        .bind_execution(&execution)
        .bind(&task.task_id)
        .bind(&task.node_id)
        .bind(task.state.as_str())
        .bind(assignee_json)
        .bind(now)
        .bind(task.deadline_at)
        .bind(task_json)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(task)
    }

    async fn await_task(
        &self,
        _context: &NodeContext,
        _execution: &ExecutionRef,
        _task_id: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn complete_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError> {
        self.update_task(context, execution, task_id, move |task, now| {
            let input = task.spec.canonicalize_input(&completion.input)?;
            task.complete(input, completion.principal, now)
        })
        .await
    }

    async fn reject_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError> {
        self.update_task(context, execution, task_id, move |task, now| {
            let input = task.spec.canonicalize_input(&completion.input)?;
            task.reject(input, completion.reason, completion.principal, now)
        })
        .await
    }

    async fn expire_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<HumanTaskReceipt, CoreError> {
        self.update_task(context, execution, task_id, |task, now| task.expire(now))
            .await
    }

    async fn cancel_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        reason: &str,
    ) -> Result<HumanTaskReceipt, CoreError> {
        let reason = reason.to_owned();
        self.update_task(context, execution, task_id, move |task, now| {
            task.cancel(reason, now)
        })
        .await
    }

    async fn peek_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<Option<HumanTaskView>, CoreError> {
        let mut connection = self
            .storage
            .pool
            .acquire()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Self::load_on(&mut connection, context, execution, task_id, false)
            .await
            .map(|task| task.map(|task| task.view()))
    }

    async fn list_tasks(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, CoreError> {
        let rows = sqlx::query(
            "SELECT task_json FROM flektor_human_tasks
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5
             ORDER BY task_id LIMIT $6",
        )
        .bind_scope(&context.execution.scope)
        .bind_execution(execution)
        .bind(i64::try_from(MAX_POSTGRES_HUMAN_TASKS + 1).unwrap_or(i64::MAX))
        .fetch_all(&self.storage.pool)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if rows.len() > MAX_POSTGRES_HUMAN_TASKS {
            return Err(CoreError::HumanTaskLimitExceeded {
                max: MAX_POSTGRES_HUMAN_TASKS,
            });
        }
        rows.into_iter()
            .map(|row| {
                let value = row
                    .try_get::<Json<Value>, _>("task_json")
                    .map_err(PostgresStorage::core_sqlx)?
                    .0;
                let task: HumanTaskRef = PostgresStorage::decode(value)?;
                Ok(task.view())
            })
            .collect()
    }
}
