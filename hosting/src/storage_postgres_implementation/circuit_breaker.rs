use async_trait::async_trait;
use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::ports::CircuitBreakerDecisionStore;
use sqlx::Row;

use crate::storage_postgres_implementation::PostgresStorage;

const MAX_INVOCATION_ID_BYTES: usize = 256;

#[async_trait]
impl CircuitBreakerDecisionStore for PostgresStorage {
    async fn resolve_admission(
        &self,
        context: &NodeContext,
        fingerprint: &str,
        proposed: Option<bool>,
    ) -> Result<Option<bool>, CoreError> {
        if !is_fingerprint(fingerprint) {
            return Err(CoreError::InvalidCommand {
                reason: "circuit breaker admission fingerprint is invalid".into(),
            });
        }
        let execution = &context.execution.execution;
        let invocation_id = context.execution.invocation_id.trim();
        if invocation_id.is_empty() || invocation_id.len() > MAX_INVOCATION_ID_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "circuit breaker invocation identity is invalid".into(),
            });
        }

        if let Some(proposed) = proposed {
            let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
            let inserted = sqlx::query_scalar::<_, bool>(
                "INSERT INTO flektor_circuit_breaker_admissions
                 (execution_id, run_id, invocation_id, fingerprint, allowed, created_at)
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (execution_id, run_id, invocation_id) DO NOTHING
                 RETURNING allowed",
            )
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .bind(invocation_id)
            .bind(fingerprint)
            .bind(proposed)
            .bind(context.authority_now())
            .fetch_optional(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
            if let Some(allowed) = inserted {
                transaction.commit().await.map_err(Self::core_sqlx)?;
                return Ok(Some(allowed));
            }
            let existing = sqlx::query(
                "SELECT fingerprint, allowed FROM flektor_circuit_breaker_admissions
                 WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3",
            )
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .bind(invocation_id)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
            let Some(existing) = existing else {
                return Err(CoreError::Store {
                    reason: "circuit breaker admission could not be resolved".into(),
                });
            };
            let existing_fingerprint: String =
                existing.try_get("fingerprint").map_err(Self::core_sqlx)?;
            if existing_fingerprint != fingerprint {
                return Err(CoreError::ExecutionConflict);
            }
            let allowed: bool = existing.try_get("allowed").map_err(Self::core_sqlx)?;
            transaction.commit().await.map_err(Self::core_sqlx)?;
            return Ok(Some(allowed));
        }

        let existing = sqlx::query(
            "SELECT fingerprint, allowed FROM flektor_circuit_breaker_admissions
             WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(invocation_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        let Some(existing) = existing else {
            return Ok(None);
        };
        let existing_fingerprint: String =
            existing.try_get("fingerprint").map_err(Self::core_sqlx)?;
        if existing_fingerprint != fingerprint {
            return Err(CoreError::ExecutionConflict);
        }
        let allowed: bool = existing.try_get("allowed").map_err(Self::core_sqlx)?;
        Ok(Some(allowed))
    }
}

fn is_fingerprint(value: &str) -> bool {
    value.len() == "sha256:".len() + 64
        && value.starts_with("sha256:")
        && value["sha256:".len()..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
