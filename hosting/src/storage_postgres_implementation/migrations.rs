use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, PgPool, Postgres, Row, Transaction};

use crate::storage_postgres_implementation::PostgresStorageError;

pub const LATEST_SCHEMA_VERSION: i64 = 54;
const MIGRATION_LOCK_ID: i64 = 0x464c_454b_544f_5250;
const MIGRATIONS: &[(i64, &str)] = &[
    (
        1,
        include_str!("../migrations/0001_execution_authority.sql"),
    ),
    (
        2,
        include_str!("../migrations/0002_durable_activations.sql"),
    ),
    (3, include_str!("../migrations/0003_backup_restore.sql")),
    (4, include_str!("../migrations/0004_scoped_state.sql")),
    (5, include_str!("../migrations/0005_timers_schedules.sql")),
    (6, include_str!("../migrations/0006_fenced_locks.sql")),
    (
        7,
        include_str!("../migrations/0007_source_bindings_event_ingress.sql"),
    ),
    (8, include_str!("../migrations/0008_virtual_queues.sql")),
    (
        9,
        include_str!("../migrations/0009_engine_membership_placement.sql"),
    ),
    (10, include_str!("../migrations/0010_human_tasks.sql")),
    (11, include_str!("../migrations/0011_entities.sql")),
    (12, include_str!("../migrations/0012_blob_references.sql")),
    (
        13,
        include_str!("../migrations/0013_worker_engine_membership.sql"),
    ),
    (
        14,
        include_str!("../migrations/0014_execution_visibility.sql"),
    ),
    (
        15,
        include_str!("../migrations/0015_visibility_schema_revision.sql"),
    ),
    (16, include_str!("../migrations/0016_durable_promises.sql")),
    (
        17,
        include_str!("../migrations/0017_promise_callback_idempotency.sql"),
    ),
    (
        18,
        include_str!("../migrations/0018_blob_upload_payload.sql"),
    ),
    (19, include_str!("../migrations/0019_s3_artifacts.sql")),
    (
        20,
        include_str!("../migrations/0020_internal_job_outbox.sql"),
    ),
    (
        21,
        include_str!("../migrations/0021_quarantined_ingress.sql"),
    ),
    (
        22,
        include_str!("../migrations/0022_flow_control_release_outbox.sql"),
    ),
    (
        23,
        include_str!("../migrations/0023_workflow_schedules.sql"),
    ),
    (
        24,
        include_str!("../migrations/0024_event_catalog_ingress_index.sql"),
    ),
    (25, include_str!("../migrations/0025_workflow_registry.sql")),
    (
        26,
        include_str!("../migrations/0026_quarantine_reprocess.sql"),
    ),
    (
        27,
        include_str!("../migrations/0027_circuit_breaker_admissions.sql"),
    ),
    (
        28,
        include_str!("../migrations/0028_schedule_dispatch_snapshots.sql"),
    ),
    (
        29,
        include_str!("../migrations/0029_schedule_occurrence_commands.sql"),
    ),
    (
        30,
        include_str!("../migrations/0030_deployment_registry.sql"),
    ),
    (
        31,
        include_str!("../migrations/0031_deployment_build_state_receipts.sql"),
    ),
    (
        32,
        include_str!("../migrations/0032_migration_receipts.sql"),
    ),
    (
        33,
        include_str!("../migrations/0033_scope_retention_archives.sql"),
    ),
    (34, include_str!("../migrations/0034_archive_lifecycle.sql")),
    (
        35,
        include_str!("../migrations/0035_schedule_admission_deferral.sql"),
    ),
    (
        36,
        include_str!("../migrations/0036_visibility_failed_node.sql"),
    ),
    (
        37,
        include_str!("../migrations/0037_batch_recovery_ledger.sql"),
    ),
    (
        38,
        include_str!("../migrations/0038_batch_recovery_preview_selector.sql"),
    ),
    (
        39,
        include_str!("../migrations/0039_schedule_receipt_principals.sql"),
    ),
    (
        40,
        include_str!("../migrations/0040_batch_recovery_completion_audit.sql"),
    ),
    (
        41,
        include_str!("../migrations/0041_batch_recovery_principal_context.sql"),
    ),
    (
        42,
        include_str!("../migrations/0042_external_execution_journal.sql"),
    ),
    (43, include_str!("../migrations/0043_event_ingress_ttl.sql")),
    (
        44,
        include_str!("../migrations/0044_job_delivery_quarantine.sql"),
    ),
    (
        45,
        include_str!("../migrations/0045_workflow_call_parent_links.sql"),
    ),
    (
        46,
        include_str!("../migrations/0046_visibility_pinned_build.sql"),
    ),
    (
        47,
        include_str!("../migrations/0047_batch_operations_action_contract.sql"),
    ),
    (
        48,
        include_str!("../migrations/0048_schedule_version_tags.sql"),
    ),
    (
        49,
        include_str!("../migrations/0049_workflow_registry_lifecycle.sql"),
    ),
    (
        50,
        include_str!("../migrations/0050_remove_stale_execution_outbox_rows.sql"),
    ),
    (
        51,
        include_str!("../migrations/0051_processed_row_sweep_indexes.sql"),
    ),
    (52, include_str!("../migrations/0052_journal_patches.sql")),
    (
        53,
        include_str!("../migrations/0053_consolidate_tables.sql"),
    ),
    (
        54,
        include_str!("../migrations/0054_execution_messages.sql"),
    ),
];

#[derive(Clone)]
pub struct PostgresMigrator {
    pool: PgPool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationReport {
    pub previous_version: i64,
    pub current_version: i64,
    pub applied_versions: Vec<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaStatus {
    pub version: i64,
    pub checksums_valid: bool,
    pub privileges_valid: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationStatus {
    pub version: i64,
    pub pending_versions: Vec<i64>,
    pub checksums_valid: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupConsistencyPoint {
    pub backup_id: String,
    pub wal_lsn: String,
    pub schema_version: i64,
}

impl PostgresMigrator {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn migrate(&self) -> Result<MigrationReport, PostgresStorageError> {
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(MIGRATION_LOCK_ID)
            .execute(&mut *connection)
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let result = self.migrate_locked(&mut connection).await;
        let unlock = sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(MIGRATION_LOCK_ID)
            .execute(&mut *connection)
            .await
            .map(|_| ())
            .map_err(PostgresStorageError::from_sqlx);
        if unlock.is_err() {
            connection
                .close()
                .await
                .map_err(PostgresStorageError::from_sqlx)?;
        }
        match (result, unlock) {
            (Ok(report), Ok(())) => Ok(report),
            (Err(error), _) => Err(error),
            (_, Err(error)) => Err(error),
        }
    }

    async fn migrate_locked(
        &self,
        connection: &mut PgConnection,
    ) -> Result<MigrationReport, PostgresStorageError> {
        let mut tx = connection
            .begin()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS flektor_schema_migrations (
                version BIGINT PRIMARY KEY,
                checksum TEXT NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )",
        )
        .execute(&mut *tx)
        .await
        .map_err(|_| PostgresStorageError::Migration)?;
        tx.commit().await.map_err(PostgresStorageError::from_sqlx)?;

        let previous_version = Self::latest_version_on(connection).await?;
        if previous_version > LATEST_SCHEMA_VERSION {
            return Err(PostgresStorageError::SchemaIncompatible);
        }
        Self::verify_recorded_checksums_on(connection, previous_version).await?;
        let mut applied_versions = Vec::new();
        for (version, source) in MIGRATIONS {
            if *version <= previous_version {
                continue;
            }
            let mut tx = connection
                .begin()
                .await
                .map_err(PostgresStorageError::from_sqlx)?;
            self.apply_migration(&mut tx, *version, source).await?;
            tx.commit()
                .await
                .map_err(|_| PostgresStorageError::Migration)?;
            applied_versions.push(*version);
        }
        Ok(MigrationReport {
            previous_version,
            current_version: Self::latest_version_on(connection).await?,
            applied_versions,
        })
    }

    pub(crate) async fn apply_migration(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        version: i64,
        source: &'static str,
    ) -> Result<(), PostgresStorageError> {
        sqlx::raw_sql(source)
            .execute(&mut **tx)
            .await
            .map_err(|_| PostgresStorageError::Migration)?;
        sqlx::query(
            "INSERT INTO flektor_schema_migrations (version, checksum)
             VALUES ($1, $2)",
        )
        .bind(version)
        .bind(Self::checksum(source))
        .execute(&mut **tx)
        .await
        .map_err(|_| PostgresStorageError::Migration)?;
        Ok(())
    }

    async fn latest_version_on(connection: &mut PgConnection) -> Result<i64, PostgresStorageError> {
        sqlx::query_scalar::<_, Option<i64>>("SELECT MAX(version) FROM flektor_schema_migrations")
            .fetch_one(connection)
            .await
            .map(|version| version.unwrap_or_default())
            .map_err(PostgresStorageError::from_sqlx)
    }

    async fn verify_recorded_checksums_on(
        connection: &mut PgConnection,
        through_version: i64,
    ) -> Result<(), PostgresStorageError> {
        for (version, source) in MIGRATIONS {
            if *version > through_version {
                continue;
            }
            let row =
                sqlx::query("SELECT checksum FROM flektor_schema_migrations WHERE version = $1")
                    .bind(version)
                    .fetch_optional(&mut *connection)
                    .await
                    .map_err(PostgresStorageError::from_sqlx)?;
            let recorded = row
                .ok_or(PostgresStorageError::SchemaIncompatible)?
                .try_get::<String, _>("checksum")
                .map_err(PostgresStorageError::from_sqlx)?;
            if recorded != Self::checksum(source) {
                return Err(PostgresStorageError::SchemaIncompatible);
            }
        }
        Ok(())
    }

    fn checksum(source: &str) -> String {
        format!("sha256:{}", hex::encode(Sha256::digest(source.as_bytes())))
    }

    pub async fn verify(&self) -> Result<SchemaStatus, PostgresStorageError> {
        let table_exists = sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('flektor_schema_migrations') IS NOT NULL",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if !table_exists {
            return Err(PostgresStorageError::SchemaIncompatible);
        }
        let version = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT MAX(version) FROM flektor_schema_migrations",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(PostgresStorageError::from_sqlx)?
        .unwrap_or_default();
        if version != LATEST_SCHEMA_VERSION {
            return Err(PostgresStorageError::SchemaIncompatible);
        }
        let restore_reconciliation_pending = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                SELECT 1 FROM flektor_storage_backup_points
                WHERE restored_at IS NOT NULL AND reconciled_at IS NULL
             )",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if restore_reconciliation_pending {
            return Err(PostgresStorageError::RestoreReconciliationRequired);
        }
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        Self::verify_recorded_checksums_on(&mut connection, LATEST_SCHEMA_VERSION).await?;
        let postgres_capabilities = sqlx::query_scalar::<_, bool>(
            "SELECT current_setting('server_version_num')::integer >= 100000
               AND to_regprocedure('pg_current_wal_lsn()') IS NOT NULL
               AND to_regprocedure('pg_advisory_lock(bigint)') IS NOT NULL",
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if !postgres_capabilities {
            return Err(PostgresStorageError::SchemaIncompatible);
        }
        let privileges_valid = sqlx::query_scalar::<_, bool>(
            "SELECT bool_and(has_table_privilege(current_user, table_name, 'SELECT,INSERT,UPDATE,DELETE'))
             FROM unnest(ARRAY[
                'flektor_executions', 'flektor_execution_events',
                'flektor_execution_idempotency', 'flektor_execution_fence_counters',
                'flektor_node_claims', 'flektor_scoped_control_receipts',
                'flektor_durable_activations', 'flektor_storage_backup_points',
                'flektor_state_scopes', 'flektor_state_key_revisions', 'flektor_state_entries',
                'flektor_durable_timers', 'flektor_durable_schedules',
                'flektor_resource_locks', 'flektor_lock_waiters',
                'flektor_source_bindings', 'flektor_event_ingress_events',
                'flektor_event_ingress_wakes', 'flektor_vqueues',
                'flektor_vqueue_items', 'flektor_engine_membership_epoch',
                'flektor_engine_membership', 'flektor_worker_placements',
                'flektor_human_tasks', 'flektor_entities',
                'flektor_entity_command_outbox', 'flektor_blob_refs',
                'flektor_blob_upload_outbox', 'flektor_workflow_registry',
                'flektor_migration_receipts'
             ]) AS table_name",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if !privileges_valid {
            return Err(PostgresStorageError::InsufficientPrivilege);
        }
        let can_read_migrations = sqlx::query_scalar::<_, bool>(
            "SELECT has_table_privilege(current_user, 'flektor_schema_migrations', 'SELECT')",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if !can_read_migrations {
            return Err(PostgresStorageError::InsufficientPrivilege);
        }
        Ok(SchemaStatus {
            version,
            checksums_valid: true,
            privileges_valid,
        })
    }

    pub async fn status(&self) -> Result<MigrationStatus, PostgresStorageError> {
        let table_exists = sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('flektor_schema_migrations') IS NOT NULL",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if !table_exists {
            return Ok(MigrationStatus {
                version: 0,
                pending_versions: MIGRATIONS.iter().map(|(version, _)| *version).collect(),
                checksums_valid: true,
            });
        }
        let version = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT MAX(version) FROM flektor_schema_migrations",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(PostgresStorageError::from_sqlx)?
        .unwrap_or_default();
        if version > LATEST_SCHEMA_VERSION {
            return Err(PostgresStorageError::SchemaIncompatible);
        }
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        Self::verify_recorded_checksums_on(&mut connection, version).await?;
        Ok(MigrationStatus {
            version,
            pending_versions: MIGRATIONS
                .iter()
                .filter_map(|(pending, _)| (*pending > version).then_some(*pending))
                .collect(),
            checksums_valid: true,
        })
    }

    pub async fn record_backup_point(
        &self,
        backup_id: &str,
    ) -> Result<BackupConsistencyPoint, PostgresStorageError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let (wal_lsn, captured_at, schema_version) =
            sqlx::query_as::<_, (String, chrono::DateTime<chrono::Utc>, i64)>(
                "SELECT pg_current_wal_lsn()::text, clock_timestamp(),
                    COALESCE((SELECT MAX(version) FROM flektor_schema_migrations), 0)",
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        sqlx::query(
            "INSERT INTO flektor_storage_backup_points
             (backup_id, wal_lsn, schema_version, captured_at)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(backup_id)
        .bind(&wal_lsn)
        .bind(schema_version)
        .bind(captured_at)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        tx.commit().await.map_err(PostgresStorageError::from_sqlx)?;
        Ok(BackupConsistencyPoint {
            backup_id: backup_id.to_owned(),
            wal_lsn,
            schema_version,
        })
    }

    pub async fn mark_restore_reconciled(
        &self,
        backup_id: &str,
    ) -> Result<(), PostgresStorageError> {
        let updated = sqlx::query(
            "UPDATE flektor_storage_backup_points
             SET reconciled_at = clock_timestamp()
             WHERE backup_id = $1 AND schema_version <= $2
               AND restored_at IS NOT NULL",
        )
        .bind(backup_id)
        .bind(LATEST_SCHEMA_VERSION)
        .execute(&self.pool)
        .await
        .map_err(PostgresStorageError::from_sqlx)?
        .rows_affected();
        if updated != 1 {
            return Err(PostgresStorageError::SchemaIncompatible);
        }
        Ok(())
    }

    pub async fn mark_restore_pending(&self, backup_id: &str) -> Result<(), PostgresStorageError> {
        let updated = sqlx::query(
            "UPDATE flektor_storage_backup_points
             SET restored_at = COALESCE(restored_at, clock_timestamp()), reconciled_at = NULL
             WHERE backup_id = $1 AND schema_version <= $2",
        )
        .bind(backup_id)
        .bind(LATEST_SCHEMA_VERSION)
        .execute(&self.pool)
        .await
        .map_err(PostgresStorageError::from_sqlx)?
        .rows_affected();
        if updated != 1 {
            return Err(PostgresStorageError::SchemaIncompatible);
        }
        Ok(())
    }
}

#[cfg(all(test, not(flektor_embedded)))]
mod tests {
    use flektor_hosting_testkit::FixturePort;
    use std::env;

    use testcontainers_modules::postgres::Postgres;

    use super::PostgresMigrator;
    use crate::storage_postgres_implementation::{
        PostgresOptions, PostgresStorage, PostgresStorageError, PostgresTls, TlsMode,
    };
    use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};

    struct TestSecretResolver(String);

    impl SecretHandleResolver for TestSecretResolver {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            if handle != "postgres/test-dsn" {
                return Err(OperatorError::new(
                    "secret.not_found",
                    "unknown test handle",
                ));
            }
            Ok(self.0.as_bytes().to_vec())
        }
    }

    #[tokio::test]
    #[expect(
        clippy::disallowed_methods,
        reason = "Service tests are opted in through the environment."
    )]
    async fn failed_migration_is_rolled_back() {
        if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            return;
        }

        let container = FixturePort::start(Postgres::default(), 5432)
            .await
            .expect("start PostgreSQL");
        let host = container.get_host().await.expect("container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("mapped PostgreSQL port");
        let resolver = TestSecretResolver(format!(
            "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
        ));
        let options = PostgresOptions::new("postgres/test-dsn")
            .with_tls(PostgresTls {
                mode: TlsMode::Disable,
                root_certificate: None,
                client_certificate: None,
                client_key: None,
            })
            .expect("test TLS configuration");
        let store = PostgresStorage::connect(options, &resolver)
            .await
            .expect("connect PostgreSQL");
        let migrator = PostgresMigrator::new(store.pool().clone());
        migrator.migrate().await.expect("install schema");

        let mut failed_tx = store.pool().begin().await.expect("begin rollback probe");
        let rollback = migrator
            .apply_migration(
                &mut failed_tx,
                90_001,
                "CREATE TABLE flektor_rollback_probe (id integer); SELECT 1 / 0;",
            )
            .await;
        assert!(matches!(rollback, Err(PostgresStorageError::Migration)));
        failed_tx
            .rollback()
            .await
            .expect("rollback failed migration");
        let rolled_back: Option<String> =
            sqlx::query_scalar("SELECT to_regclass('flektor_rollback_probe')::text")
                .fetch_one(store.pool())
                .await
                .expect("check rollback table");
        assert!(rolled_back.is_none());
        store.pool().close().await;
    }
}
