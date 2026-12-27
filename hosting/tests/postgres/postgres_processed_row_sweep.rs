#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::array::from_fn;
use std::env::var as EnvVar;
use std::fs::read_to_string;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::ports::ResourceLifecycle;
use flektor_host::storage_postgres_implementation::{
    MAX_PROCESSED_ROW_SWEEP_BATCH, MIN_PROCESSED_ROW_AGE, MIN_PROCESSED_ROW_SWEEP_PERIOD,
    PostgresModuleSet, PostgresOptions, PostgresProcessedRowSweeper, PostgresStorage,
    PostgresStorageError, PostgresTls, ProcessedRowSweepTotals, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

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

async fn start_store() -> Option<(ContainerAsync<Postgres>, PostgresStorage)> {
    start_store_with(PostgresModuleSet::all()).await
}

async fn start_store_with(
    modules: PostgresModuleSet,
) -> Option<(ContainerAsync<Postgres>, PostgresStorage)> {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL processed-row sweep: set FLEKTOR_TEST_SERVICES=1");
        return None;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL processed-row sweep: Docker is unavailable");
        return None;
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
        .with_modules(modules)
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("apply migrations");
    Some((container, storage))
}

async fn insert_release(
    storage: &PostgresStorage,
    transition: &str,
    acknowledged_at: Option<DateTime<Utc>>,
) {
    sqlx::query(
        "INSERT INTO flektor_flow_control_releases
            (execution_id, run_id, transition_id, created_at, acknowledged_at)
         VALUES ('execution', 'run', $1, $2, $3)",
    )
    .bind(transition)
    .bind(Utc::now() - ChronoDuration::hours(2))
    .bind(acknowledged_at)
    .execute(storage.pool())
    .await
    .expect("insert release");
}

async fn count(storage: &PostgresStorage, table: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(storage.pool())
        .await
        .expect("count rows")
}

async fn insert_visibility_update(
    storage: &PostgresStorage,
    sequence: i64,
    indexed_at: Option<DateTime<Utc>>,
) {
    let mut connection = storage.pool().acquire().await.expect("connection");
    sqlx::query("SET session_replication_role = replica")
        .execute(&mut *connection)
        .await
        .expect("disable foreign-key triggers for the fixture");
    sqlx::query(
        "INSERT INTO flektor_visibility_index_updates
            (organization_id, project_id, environment, sequence, execution_id, run_id,
             source_revision, schema_version, payload, created_at, indexed_at)
         VALUES ('org', 'project', 'env', $1, $2, 'run', $1, 1, '{}'::jsonb, $3, $4)",
    )
    .bind(sequence)
    .bind(format!("execution-{sequence}"))
    .bind(Utc::now() - ChronoDuration::hours(2))
    .bind(indexed_at)
    .execute(&mut *connection)
    .await
    .expect("insert visibility update");
    // The connection returns to the pool, so later statements must fire triggers again.
    sqlx::query("RESET session_replication_role")
        .execute(&mut *connection)
        .await
        .expect("restore the triggers");
}

async fn insert_activation(
    storage: &PostgresStorage,
    id: &str,
    state: &str,
    committed_at: Option<DateTime<Utc>>,
) {
    sqlx::query(
        "INSERT INTO flektor_durable_activations
            (activation_id, idempotency_key, intent_digest, queue, state, fence,
             delivery_attempt, semantic_committed_at, updated_at, record_json)
         VALUES ($1, $1, 'digest', 'queue', $2, 0, 0, $3, now(), '{}'::jsonb)",
    )
    .bind(id)
    .bind(state)
    .bind(committed_at)
    .execute(storage.pool())
    .await
    .expect("insert activation");
}

#[tokio::test]
async fn sweep_rejects_a_batch_or_age_outside_the_accepted_range() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Act
    let zero_batch = PostgresProcessedRowSweeper::new(storage.clone(), 0, MIN_PROCESSED_ROW_AGE);
    let large_batch = PostgresProcessedRowSweeper::new(
        storage.clone(),
        MAX_PROCESSED_ROW_SWEEP_BATCH + 1,
        MIN_PROCESSED_ROW_AGE,
    );
    let short_age = PostgresProcessedRowSweeper::new(storage, 10, Duration::from_secs(1));

    // Assert
    for result in [zero_batch, large_batch, short_age] {
        assert!(matches!(
            result,
            Err(PostgresStorageError::InvalidOption { .. })
        ));
    }
}

#[tokio::test]
async fn sweep_removes_only_processed_rows_older_than_the_age_and_honors_the_batch() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let now = Utc::now();
    let old = now - ChronoDuration::hours(1);
    let recent = now - ChronoDuration::seconds(10);

    // Arrange
    insert_release(&storage, "old-1", Some(old)).await;
    insert_release(&storage, "old-2", Some(old)).await;
    insert_release(&storage, "old-3", Some(old)).await;
    insert_release(&storage, "recent", Some(recent)).await;
    insert_release(&storage, "pending", None).await;
    sqlx::query(
        "INSERT INTO flektor_visibility_scopes
            (organization_id, project_id, environment, enabled, next_sequence, indexed_through)
         VALUES ('org', 'project', 'env', TRUE, 10, 3)",
    )
    .execute(storage.pool())
    .await
    .expect("insert visibility scope");
    insert_visibility_update(&storage, 1, Some(old)).await;
    insert_visibility_update(&storage, 2, Some(recent)).await;
    insert_visibility_update(&storage, 3, None).await;
    insert_visibility_update(&storage, 4, Some(old)).await;
    insert_activation(&storage, "old-terminal", "semantic_committed", Some(old)).await;
    insert_activation(
        &storage,
        "recent-terminal",
        "semantic_committed",
        Some(recent),
    )
    .await;
    insert_activation(&storage, "pending", "pending", None).await;
    let sweeper = PostgresProcessedRowSweeper::new(storage.clone(), 2, MIN_PROCESSED_ROW_AGE)
        .expect("sweeper");

    // Act
    let first = sweeper.sweep(now).await.expect("first sweep");
    let second = sweeper.sweep(now).await.expect("second sweep");

    // Assert
    assert_eq!(first.flow_control_releases, 2);
    assert_eq!(second.flow_control_releases, 1);
    assert_eq!(first.visibility_updates, 1);
    assert_eq!(second.visibility_updates, 0);
    assert_eq!(first.durable_activations, 1);
    assert_eq!(second.durable_activations, 0);
    assert_eq!(count(&storage, "flektor_flow_control_releases").await, 2);
    assert_eq!(count(&storage, "flektor_visibility_index_updates").await, 3);
    assert_eq!(count(&storage, "flektor_durable_activations").await, 2);
}

#[tokio::test]
async fn sweep_resource_removes_old_processed_rows_until_it_is_shut_down() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Arrange
    insert_release(&storage, "old", Some(Utc::now() - ChronoDuration::hours(1))).await;
    insert_release(&storage, "pending", None).await;
    let resource = PostgresProcessedRowSweeper::new(storage.clone(), 10, MIN_PROCESSED_ROW_AGE)
        .expect("sweeper")
        .resource(MIN_PROCESSED_ROW_SWEEP_PERIOD)
        .expect("resource");

    // Act
    resource.start().expect("start sweep");
    TimeTimeout(Duration::from_secs(10), async {
        while count(&storage, "flektor_flow_control_releases").await != 1 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("the sweep removes the old acknowledged row");
    let healthy = resource.health().await;
    resource
        .shutdown(Duration::from_secs(5))
        .await
        .expect("shutdown");
    let after_shutdown = resource.health().await;
    let totals = resource.totals();

    // Assert
    assert!(healthy.is_ok());
    assert!(after_shutdown.is_err());
    assert_eq!(count(&storage, "flektor_flow_control_releases").await, 1);
    assert_eq!(totals.removed.flow_control_releases, 1);
    assert_eq!(totals.removed.visibility_updates, 0);
    assert_eq!(totals.failed_sweeps, 0);
}

#[tokio::test]
async fn sweep_resource_rejects_a_period_below_the_minimum() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Act
    let result = PostgresProcessedRowSweeper::new(storage, 10, MIN_PROCESSED_ROW_AGE)
        .expect("sweeper")
        .resource(Duration::from_millis(10));

    // Assert
    assert!(matches!(
        result,
        Err(PostgresStorageError::InvalidOption { .. })
    ));
}

/// Inserts `rows` acknowledged releases that are old enough to be swept.
async fn insert_old_releases(storage: &PostgresStorage, prefix: &str, rows: i64) {
    sqlx::query(
        "INSERT INTO flektor_flow_control_releases
            (execution_id, run_id, transition_id, created_at, acknowledged_at)
         SELECT 'execution', 'run', $1 || n, now() - interval '2 hours',
                now() - interval '1 hour'
         FROM generate_series(1, $2) AS n",
    )
    .bind(prefix)
    .bind(rows)
    .execute(storage.pool())
    .await
    .expect("insert releases");
}

/// Stores two old processed rows in each swept table.
async fn insert_processed_rows_in_every_table(storage: &PostgresStorage) {
    let old = Utc::now() - ChronoDuration::hours(1);
    insert_old_releases(storage, "old-", 2).await;
    sqlx::query(
        "INSERT INTO flektor_visibility_scopes
            (organization_id, project_id, environment, enabled, next_sequence, indexed_through)
         VALUES ('org', 'project', 'env', TRUE, 10, 2)",
    )
    .execute(storage.pool())
    .await
    .expect("insert visibility scope");
    for sequence in 1..=2 {
        insert_visibility_update(storage, sequence, Some(old)).await;
        insert_activation(
            storage,
            &format!("terminal-{sequence}"),
            "semantic_committed",
            Some(old),
        )
        .await;
    }
}

const SWEPT_TABLES: [&str; 3] = [
    "flektor_flow_control_releases",
    "flektor_visibility_index_updates",
    "flektor_durable_activations",
];

async fn swept_table_counts(storage: &PostgresStorage) -> [i64; 3] {
    let mut counts = [0; 3];
    for (slot, table) in counts.iter_mut().zip(SWEPT_TABLES) {
        *slot = count(storage, table).await;
    }
    counts
}

fn removed(totals: ProcessedRowSweepTotals) -> [u64; 3] {
    [
        totals.removed.flow_control_releases,
        totals.removed.visibility_updates,
        totals.removed.durable_activations,
    ]
}

async fn execute(storage: &PostgresStorage, sql: String) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(storage.pool())
        .await
        .expect("fixture statement");
}

/// Runs the periodic resource against `storage` until `failures` sweeps have failed, lets `repair`
/// remove the fault, and waits for the tables to drain.
///
/// Returns the totals and table counts seen during the fault and after the retry.
async fn totals_across_a_fault(
    storage: &PostgresStorage,
    repair: String,
) -> [(ProcessedRowSweepTotals, [i64; 3]); 2] {
    let resource = PostgresProcessedRowSweeper::new(storage.clone(), 10, MIN_PROCESSED_ROW_AGE)
        .expect("sweeper")
        .resource(MIN_PROCESSED_ROW_SWEEP_PERIOD)
        .expect("resource");
    resource.start().expect("start sweep");
    // Two failed sweeps show that a retry against the same fault credits nothing twice.
    TimeTimeout(Duration::from_secs(20), async {
        while resource.totals().failed_sweeps < 2 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("the sweep fails twice");
    let during = (resource.totals(), swept_table_counts(storage).await);
    execute(storage, repair).await;
    TimeTimeout(Duration::from_secs(20), async {
        while swept_table_counts(storage).await != [0; 3] {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("the retry drains the tables");
    resource
        .shutdown(Duration::from_secs(5))
        .await
        .expect("shutdown");
    [
        during,
        (resource.totals(), swept_table_counts(storage).await),
    ]
}

#[tokio::test]
async fn failed_module_discovery_keeps_the_credit_for_the_deleted_releases() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Arrange
    insert_processed_rows_in_every_table(&storage).await;
    execute(
        &storage,
        "ALTER TABLE flektor_schema_migrations RENAME TO hidden_migrations".into(),
    )
    .await;

    // Act
    let [(during, left), (after, drained)] = totals_across_a_fault(
        &storage,
        "ALTER TABLE hidden_migrations RENAME TO flektor_schema_migrations".into(),
    )
    .await;

    // Assert
    assert_eq!(removed(during), [2, 0, 0]);
    assert_eq!(left, [0, 2, 2]);
    assert_eq!(removed(after), [2, 2, 2]);
    assert_eq!(drained, [0; 3]);
}

#[tokio::test]
async fn a_failed_table_keeps_the_credit_for_the_tables_before_it() {
    for (failing, table) in SWEPT_TABLES.into_iter().enumerate() {
        let Some((_container, storage)) = start_store().await else {
            return;
        };

        // Arrange
        insert_processed_rows_in_every_table(&storage).await;
        execute(
            &storage,
            format!(
                "CREATE FUNCTION reject_delete() RETURNS trigger LANGUAGE plpgsql
                 AS $$ BEGIN RAISE EXCEPTION 'injected delete failure'; END $$;
                 CREATE TRIGGER reject_delete BEFORE DELETE ON {table}
                 FOR EACH STATEMENT EXECUTE FUNCTION reject_delete()"
            ),
        )
        .await;

        // Act
        let [(during, left), (after, drained)] =
            totals_across_a_fault(&storage, format!("DROP TRIGGER reject_delete ON {table}")).await;

        // Assert
        let credited: [u64; 3] = from_fn(|index| if index < failing { 2 } else { 0 });
        let remaining: [i64; 3] = from_fn(|index| if index < failing { 0 } else { 2 });
        assert_eq!(removed(during), credited, "credit while {table} fails");
        assert_eq!(left, remaining, "rows while {table} fails");
        assert_eq!(removed(after), [2, 2, 2]);
        assert_eq!(drained, [0; 3]);
    }
}

#[tokio::test]
async fn sweep_skips_the_tables_of_disabled_modules() {
    let Some((_container, storage)) = start_store_with(PostgresModuleSet::default()).await else {
        return;
    };

    // Arrange
    insert_old_releases(&storage, "old-", 2).await;
    let sweeper =
        PostgresProcessedRowSweeper::new(storage, 10, MIN_PROCESSED_ROW_AGE).expect("sweeper");

    // Act
    let report = sweeper.sweep(Utc::now()).await.expect("sweep");

    // Assert
    assert_eq!(report.flow_control_releases, 2);
    assert_eq!(report.visibility_updates, 0);
    assert_eq!(report.durable_activations, 0);
}

#[tokio::test]
async fn sweep_skips_a_locked_row_and_removes_it_once_unlocked() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Arrange
    insert_old_releases(&storage, "old-", 3).await;
    let mut holder = storage.pool().begin().await.expect("lock transaction");
    sqlx::query(
        "SELECT 1 FROM flektor_flow_control_releases WHERE transition_id = 'old-1' FOR UPDATE",
    )
    .execute(&mut *holder)
    .await
    .expect("lock one release");
    let sweeper = PostgresProcessedRowSweeper::new(storage.clone(), 10, MIN_PROCESSED_ROW_AGE)
        .expect("sweeper");

    // Act
    let locked = sweeper.sweep(Utc::now()).await.expect("sweep with lock");
    holder.rollback().await.expect("release the lock");
    let unlocked = sweeper.sweep(Utc::now()).await.expect("sweep without lock");

    // Assert
    assert_eq!(locked.flow_control_releases, 2);
    assert_eq!(unlocked.flow_control_releases, 1);
    assert_eq!(count(&storage, "flektor_flow_control_releases").await, 0);
}

/// One simulated hour of a 60 s period at full batches: each tick adds the arrivals of one period
/// and sweeps once.
#[tokio::test]
async fn backlog_grows_by_the_arrivals_above_one_batch_per_period() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let sweeper = PostgresProcessedRowSweeper::new(
        storage.clone(),
        MAX_PROCESSED_ROW_SWEEP_BATCH,
        MIN_PROCESSED_ROW_AGE,
    )
    .expect("sweeper");
    // 15 rows/s is below the capacity of 1,000 rows per 60 s; 25 rows/s is above it.
    for (prefix, per_tick, backlog) in [("below", 900, 0), ("above", 1_500, 30_000)] {
        // Act
        for tick in 0..60 {
            insert_old_releases(&storage, &format!("{prefix}-{tick}-"), per_tick).await;
            sweeper.sweep(Utc::now()).await.expect("sweep");
        }

        // Assert
        assert_eq!(
            count(&storage, "flektor_flow_control_releases").await,
            backlog,
            "{prefix} capacity"
        );
    }
}

#[tokio::test]
async fn the_documented_query_reports_the_eligible_rows() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Arrange
    insert_processed_rows_in_every_table(&storage).await;
    let guide = Path::new(env!("CARGO_MANIFEST_DIR")).join("../docs/operations/data-handling.md");
    let guide = read_to_string(guide).expect("data handling guide");
    let query = guide
        .split_once("```sql\n")
        .and_then(|(_, rest)| rest.split_once("```"))
        .expect("diagnostic query")
        .0;

    // Act
    let rows: Vec<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT table_name, eligible_rows FROM ({}) AS report ORDER BY table_name",
        query.trim_end().trim_end_matches(';')
    )))
    .fetch_all(storage.pool())
    .await
    .expect("run the diagnostic query");

    // Assert
    assert_eq!(
        rows,
        [
            ("durable_activations".to_owned(), 2),
            ("flow_control_releases".to_owned(), 2),
            ("visibility_updates".to_owned(), 2),
        ]
    );
}
