//! Receipts of idempotent control commands, in one table for every command kind.

use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
use serde::Serialize;
use serde::de::DeserializeOwned;
use sqlx::{PgConnection, Postgres, Row, Transaction, types::Json};
use sqlx_core::executor::Executor;

use crate::storage_postgres_implementation::query_keys::BindKeys;

/// The values that the `kind` column accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CommandReceiptKind {
    WorkflowSchedule,
    RolloutPolicy,
    BuildState,
    RetentionPolicy,
    RetentionHold,
    ArchivePurge,
    ArchiveRestore,
}

impl CommandReceiptKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::WorkflowSchedule => "workflow_schedule",
            Self::RolloutPolicy => "rollout_policy",
            Self::BuildState => "build_state",
            Self::RetentionPolicy => "retention_policy",
            Self::RetentionHold => "retention_hold",
            Self::ArchivePurge => "archive_purge",
            Self::ArchiveRestore => "archive_restore",
        }
    }

    /// Deletes the receipts of this kind in every scope of an organization.
    pub(crate) async fn remove_organization(
        self,
        connection: &mut PgConnection,
        organization_id: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "DELETE FROM flektor_command_receipts WHERE organization_id = $1 AND kind = $2",
        )
        .bind(organization_id)
        .bind(self.as_str())
        .execute(connection)
        .await?;
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) enum CommandReceiptError {
    /// The command ID already belongs to a request with another fingerprint.
    Conflict,
    Database(sqlx::Error),
}

impl From<sqlx::Error> for CommandReceiptError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// Identifies one command inside its scope and kind.
pub(crate) struct CommandReceiptKey<'a> {
    scope: &'a ProductScope,
    kind: CommandReceiptKind,
    target_key: String,
    command_id: &'a str,
}

impl<'a> CommandReceiptKey<'a> {
    /// A command ID that is unique in the scope.
    pub(crate) fn new(
        scope: &'a ProductScope,
        kind: CommandReceiptKind,
        command_id: &'a str,
    ) -> Self {
        Self {
            scope,
            kind,
            target_key: String::new(),
            command_id,
        }
    }

    /// A command ID that is unique only inside one execution.
    pub(crate) fn for_execution(
        scope: &'a ProductScope,
        kind: CommandReceiptKind,
        execution: &ExecutionRef,
        command_id: &'a str,
    ) -> Self {
        Self {
            scope,
            kind,
            target_key: Self::length_prefixed(&[
                execution.execution_id.as_str(),
                execution.run_id.as_str(),
            ]),
            command_id,
        }
    }

    /// Joins parts so that two different lists never give the same text.
    fn length_prefixed(parts: &[&str]) -> String {
        parts
            .iter()
            .map(|part| format!("{}:{part}", part.len()))
            .collect()
    }

    /// Returns the receipt of an earlier identical command.
    ///
    /// The command stays locked until the transaction ends, so a concurrent command with the same
    /// ID waits here and then reads the committed receipt.
    pub(crate) async fn replay<T: DeserializeOwned>(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        fingerprint: &str,
    ) -> Result<Option<T>, CommandReceiptError> {
        let identity = Self::length_prefixed(&[
            &self.scope.organization_id,
            &self.scope.project_id,
            &self.scope.environment,
            self.kind.as_str(),
            &self.target_key,
            self.command_id,
        ]);
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(identity)
            .execute(&mut **transaction)
            .await?;
        let Some((stored_fingerprint, receipt)) = self.read(&mut **transaction).await? else {
            return Ok(None);
        };
        if stored_fingerprint != fingerprint {
            return Err(CommandReceiptError::Conflict);
        }
        Ok(Some(receipt))
    }

    /// Reads the stored receipt without a lock and without a fingerprint comparison.
    pub(crate) async fn load<T: DeserializeOwned>(
        &self,
        executor: impl Executor<'_, Database = Postgres>,
    ) -> Result<Option<T>, sqlx::Error> {
        Ok(self.read(executor).await?.map(|(_, receipt)| receipt))
    }

    /// Stores the receipt in the transaction that applies the command.
    pub(crate) async fn record<T: Serialize + Sync>(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        fingerprint: &str,
        receipt: &T,
        created_at: DateTime<Utc>,
    ) -> Result<(), CommandReceiptError> {
        sqlx::query(
            "INSERT INTO flektor_command_receipts
             (organization_id, project_id, environment, kind, target_key, command_id,
              fingerprint, receipt_json, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind_scope(self.scope)
        .bind(self.kind.as_str())
        .bind(&self.target_key)
        .bind(self.command_id)
        .bind(fingerprint)
        .bind(Json(receipt))
        .bind(created_at)
        .execute(&mut **transaction)
        .await?;
        Ok(())
    }

    async fn read<T: DeserializeOwned>(
        &self,
        executor: impl Executor<'_, Database = Postgres>,
    ) -> Result<Option<(String, T)>, sqlx::Error> {
        let row = sqlx::query(
            "SELECT fingerprint, receipt_json FROM flektor_command_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND kind = $4 AND target_key = $5 AND command_id = $6",
        )
        .bind_scope(self.scope)
        .bind(self.kind.as_str())
        .bind(&self.target_key)
        .bind(self.command_id)
        .fetch_optional(executor)
        .await?;
        row.map(|row| {
            let fingerprint = row.try_get("fingerprint")?;
            let receipt = row.try_get::<Json<T>, _>("receipt_json")?.0;
            Ok((fingerprint, receipt))
        })
        .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::{CommandReceiptKey, CommandReceiptKind};
    use flektor_contracts::domain::context::{ExecutionRef, ProductScope};

    #[test]
    fn target_keys_of_different_executions_never_match() {
        // Arrange
        let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
        let target = |execution_id: &str, run_id: &str| {
            let execution = ExecutionRef::new(execution_id, run_id).expect("execution");
            CommandReceiptKey::for_execution(
                &scope,
                CommandReceiptKind::ArchivePurge,
                &execution,
                "purge",
            )
            .target_key
        };

        // Act
        let shifted = [target("order-1", "2"), target("order-", "12")];
        let scoped = CommandReceiptKey::new(&scope, CommandReceiptKind::BuildState, "purge");

        // Assert
        assert_ne!(shifted[0], shifted[1]);
        assert_eq!(shifted[0], target("order-1", "2"));
        assert_eq!(scoped.target_key, "");
    }
}
