use crate::storage_postgres_implementation::PostgresModule;
use crate::storage_postgres_implementation::PostgresStorageError;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext},
    error::CoreError,
    state::FencingToken,
    utils::Component,
};
use flektor_contracts::ports::{LockAcquireRequest, LockAcquireResult, LockPort};
use sqlx::Row;

use crate::storage_postgres_implementation::PostgresStorage;
use crate::storage_postgres_implementation::query_keys::BindKeys;

/// Persists resource locks and monotonic fencing counters in the execution authority.
#[derive(Clone)]
pub struct PostgresLockPort {
    storage: PostgresStorage,
}

impl PostgresLockPort {
    /// Creates a lock adapter that shares the execution authority's PostgreSQL pool.
    pub fn new(storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Locks)?;
        Ok(Self { storage })
    }

    fn validate_request(request: &LockAcquireRequest) -> Result<(), CoreError> {
        request.execution.validate()?;
        Component::validate(&request.invocation_id, "lock invocation id")?;
        Component::validate(&request.lock_key, "lock key")?;
        Component::validate(&request.owner_token, "lock owner token")?;
        if request.ttl.is_some_and(|ttl| ttl.is_zero()) {
            return Err(CoreError::InvalidCommand {
                reason: "lock ttl must be positive".into(),
            });
        }
        Ok(())
    }

    fn scope_key(context: &NodeContext) -> Result<String, CoreError> {
        context.execution.scope.validate()?;
        serde_json::to_string(&context.execution.scope).map_err(|_| CoreError::Store {
            reason: "PostgreSQL lock scope encoding failed".into(),
        })
    }

    fn wait_id(scope_key: &str, request: &LockAcquireRequest) -> Result<String, CoreError> {
        let fingerprint = Component::fingerprint(&(
            scope_key,
            &request.execution,
            &request.invocation_id,
            &request.lock_key,
            &request.owner_token,
        ))?;
        Ok(format!("lock-wait-{fingerprint}"))
    }

    fn deadline(now: DateTime<Utc>, duration: Duration) -> Result<DateTime<Utc>, CoreError> {
        PostgresStorage::lease_expiry(now, duration)
    }

    async fn waiting_result(
        &self,
        transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        context: &NodeContext,
        request: &LockAcquireRequest,
        scope_key: &str,
    ) -> Result<LockAcquireResult, CoreError> {
        let wait_id = Self::wait_id(scope_key, request)?;
        let expires_at = request
            .wait
            .map(|wait| Self::deadline(context.now(), wait))
            .transpose()?;
        sqlx::query(
            "INSERT INTO flektor_lock_waiters
                (wait_id, scope_key, lock_key, execution_id, run_id, invocation_id,
                 owner_token, expires_at, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (wait_id) DO NOTHING",
        )
        .bind(&wait_id)
        .bind(scope_key)
        .bind(&request.lock_key)
        .bind_execution(&request.execution)
        .bind(&request.invocation_id)
        .bind(&request.owner_token)
        .bind(expires_at)
        .bind(context.now())
        .execute(&mut **transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let expires_at = sqlx::query_scalar::<_, Option<DateTime<Utc>>>(
            "SELECT expires_at FROM flektor_lock_waiters WHERE wait_id = $1",
        )
        .bind(&wait_id)
        .fetch_one(&mut **transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(LockAcquireResult::Waiting {
            wait_id,
            expires_at,
        })
    }
}

#[async_trait]
impl LockPort for PostgresLockPort {
    async fn acquire_or_wait(
        &self,
        context: &NodeContext,
        request: LockAcquireRequest,
    ) -> Result<LockAcquireResult, CoreError> {
        Self::validate_request(&request)?;
        if context.execution.execution != request.execution {
            return Err(CoreError::InvalidCommand {
                reason: "lock request execution does not match its context".into(),
            });
        }
        let scope_key = Self::scope_key(context)?;
        let now = context.now();
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query(
            "INSERT INTO flektor_resource_locks
                (scope_key, lock_key, revision, fencing_token, updated_at)
             VALUES ($1, $2, 0, 0, $3)
             ON CONFLICT (scope_key, lock_key) DO NOTHING",
        )
        .bind(&scope_key)
        .bind(&request.lock_key)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let row = sqlx::query(
            "SELECT revision, fencing_token, execution_id, run_id, invocation_id,
                    owner_token, expires_at
             FROM flektor_resource_locks
             WHERE scope_key = $1 AND lock_key = $2 FOR UPDATE",
        )
        .bind(&scope_key)
        .bind(&request.lock_key)
        .fetch_one(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let revision: i64 = row
            .try_get("revision")
            .map_err(PostgresStorage::core_sqlx)?;
        let fencing_token: i64 = row
            .try_get("fencing_token")
            .map_err(PostgresStorage::core_sqlx)?;
        let active_execution: Option<String> = row
            .try_get("execution_id")
            .map_err(PostgresStorage::core_sqlx)?;
        let active_run: Option<String> =
            row.try_get("run_id").map_err(PostgresStorage::core_sqlx)?;
        let active_invocation: Option<String> = row
            .try_get("invocation_id")
            .map_err(PostgresStorage::core_sqlx)?;
        let active_owner: Option<String> = row
            .try_get("owner_token")
            .map_err(PostgresStorage::core_sqlx)?;
        let active_expires_at: Option<DateTime<Utc>> = row
            .try_get("expires_at")
            .map_err(PostgresStorage::core_sqlx)?;
        let same_owner = active_execution.as_deref()
            == Some(request.execution.execution_id.as_str())
            && active_run.as_deref() == Some(request.execution.run_id.as_str())
            && active_invocation.as_deref() == Some(request.invocation_id.as_str())
            && active_owner.as_deref() == Some(request.owner_token.as_str());
        let active =
            active_owner.is_some() && active_expires_at.is_none_or(|expires_at| expires_at > now);

        let expected_revision_matches = request.expected_revision.is_none_or(|expected| {
            expected == revision || (same_owner && expected.checked_add(1) == Some(revision))
        });
        if !expected_revision_matches {
            return Err(CoreError::ExecutionConflict);
        }
        if same_owner && active {
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(LockAcquireResult::Acquired {
                fencing_token: FencingToken(
                    u64::try_from(fencing_token).map_err(|_| CoreError::InvalidFencing)?,
                ),
                revision,
                expires_at: active_expires_at,
            });
        }
        if active {
            let result = self
                .waiting_result(&mut transaction, context, &request, &scope_key)
                .await?;
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(result);
        }

        let next_revision = revision.checked_add(1).ok_or(CoreError::InvalidFencing)?;
        let next_fencing_token = fencing_token
            .checked_add(1)
            .ok_or(CoreError::InvalidFencing)?;
        let expires_at = request
            .ttl
            .map(|ttl| Self::deadline(now, ttl))
            .transpose()?;
        sqlx::query(
            "UPDATE flektor_resource_locks
             SET revision = $1, fencing_token = $2,
                 execution_id = $3, run_id = $4, invocation_id = $5,
                 owner_token = $6, expires_at = $7, updated_at = $8
             WHERE scope_key = $9 AND lock_key = $10",
        )
        .bind(next_revision)
        .bind(next_fencing_token)
        .bind_execution(&request.execution)
        .bind(&request.invocation_id)
        .bind(&request.owner_token)
        .bind(expires_at)
        .bind(now)
        .bind(&scope_key)
        .bind(&request.lock_key)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query("DELETE FROM flektor_lock_waiters WHERE wait_id = $1")
            .bind(Self::wait_id(&scope_key, &request)?)
            .execute(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(LockAcquireResult::Acquired {
            fencing_token: FencingToken(
                u64::try_from(next_fencing_token).map_err(|_| CoreError::InvalidFencing)?,
            ),
            revision: next_revision,
            expires_at,
        })
    }

    async fn release(
        &self,
        context: &NodeContext,
        lock_key: &str,
        owner_token: &str,
        fencing_token: &FencingToken,
    ) -> Result<(), CoreError> {
        Component::validate(lock_key, "lock key")?;
        Component::validate(owner_token, "lock owner token")?;
        let scope_key = Self::scope_key(context)?;
        let fencing_token =
            i64::try_from(fencing_token.0).map_err(|_| CoreError::InvalidFencing)?;
        let updated = sqlx::query(
            "UPDATE flektor_resource_locks
             SET revision = revision + 1, execution_id = NULL, run_id = NULL,
                 invocation_id = NULL, owner_token = NULL, expires_at = NULL,
                 updated_at = $1
             WHERE scope_key = $2 AND lock_key = $3 AND owner_token = $4 AND fencing_token = $5
               AND (expires_at IS NULL OR expires_at > $1)",
        )
        .bind(context.now())
        .bind(scope_key)
        .bind(lock_key)
        .bind(owner_token)
        .bind(fencing_token)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if updated != 1 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }

    async fn release_owner(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<usize, CoreError> {
        execution.validate()?;
        let scope_key = Self::scope_key(context)?;
        let released = sqlx::query(
            "UPDATE flektor_resource_locks
             SET revision = revision + 1, execution_id = NULL, run_id = NULL,
                 invocation_id = NULL, owner_token = NULL, expires_at = NULL,
                 updated_at = $1
             WHERE scope_key = $2 AND execution_id = $3 AND run_id = $4
               AND owner_token IS NOT NULL",
        )
        .bind(context.now())
        .bind(scope_key)
        .bind_execution(execution)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        usize::try_from(released).map_err(|_| CoreError::InvalidFencing)
    }

    async fn cancel_wait(&self, context: &NodeContext, wait_id: &str) -> Result<(), CoreError> {
        Component::validate(wait_id, "lock wait id")?;
        let scope_key = Self::scope_key(context)?;
        sqlx::query("DELETE FROM flektor_lock_waiters WHERE scope_key = $1 AND wait_id = $2")
            .bind(scope_key)
            .bind(wait_id)
            .execute(self.storage.pool())
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use flektor_contracts::domain::{
        context::{ExecutionRef, NodeContext},
        node::NodeDefinition,
    };
    use flektor_contracts::ports::LockAcquireRequest;

    use super::PostgresLockPort;

    fn request() -> LockAcquireRequest {
        LockAcquireRequest {
            execution: ExecutionRef::new("execution", "run").expect("execution ref"),
            invocation_id: "invocation".into(),
            node: NodeDefinition::default(),
            lock_key: "resource".into(),
            owner_token: "owner".into(),
            ttl: None,
            wait: None,
            expected_revision: None,
        }
    }

    #[test]
    fn lock_wait_identity_is_stable_for_a_replayed_acquisition() {
        // Arrange
        let request = request();
        let context = NodeContext::new();
        let scope_key = PostgresLockPort::scope_key(&context).expect("scope key");

        // Act
        let first = PostgresLockPort::wait_id(&scope_key, &request);
        let replay = PostgresLockPort::wait_id(&scope_key, &request);

        // Assert
        assert_eq!(first, replay);
    }
}
