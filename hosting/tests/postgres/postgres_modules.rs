#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::BTreeSet;

use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::workflow::WorkflowStatus;
use flektor_contracts::ports::{
    ExecutionJournalStore, ExecutionRetentionStore, PurgeScope, StartRequest,
};
use flektor_host::storage_postgres_implementation::{
    ModuleVersion, PostgresBase, PostgresLockPort, PostgresModule, PostgresModuleSet,
    PostgresPromiseStore, PostgresStorage, PostgresStorageError, PostgresVisibilityIndexer,
    PromiseEscrowKey, VisibilityOptions,
};
use sqlx::AssertSqlSafe;
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::join;

use crate::postgres_terminal_wakeups::{connect_with, start_database};
use crate::postgres_visibility::{commit_status, execution_view, test_context};

/// A server where each test creates the empty databases that it needs.
struct Server {
    _container: ContainerAsync<Postgres>,
    dsn: String,
    owner: PostgresStorage,
}

impl Server {
    async fn start() -> Option<Self> {
        let (container, dsn) = start_database().await?;
        let owner = connect_with(&dsn, PostgresBase::Minimal.modules()).await;
        Some(Self {
            _container: container,
            dsn,
            owner,
        })
    }

    async fn create_database(&self, name: &str) {
        sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(self.owner.pool())
            .await
            .expect("create database");
    }

    async fn connect(&self, name: &str, modules: PostgresModuleSet) -> PostgresStorage {
        connect_with(
            &self.dsn.replace("/postgres?", &format!("/{name}?")),
            modules,
        )
        .await
    }

    async fn empty_database(&self, name: &str, modules: PostgresModuleSet) -> PostgresStorage {
        self.create_database(name).await;
        self.connect(name, modules).await
    }
}

async fn tables(storage: &PostgresStorage) -> BTreeSet<String> {
    sqlx::query_scalar::<_, String>(
        "SELECT tablename::text FROM pg_tables WHERE schemaname = current_schema()",
    )
    .fetch_all(storage.pool())
    .await
    .expect("list tables")
    .into_iter()
    .collect()
}

fn declared_tables(modules: PostgresModuleSet) -> BTreeSet<String> {
    modules
        .iter()
        .flat_map(PostgresModule::tables)
        .map(|table| (*table).to_owned())
        .collect()
}

fn every_version(modules: impl Iterator<Item = PostgresModule>) -> Vec<ModuleVersion> {
    modules
        .flat_map(|module| {
            (1..=module.latest_version()).map(move |version| ModuleVersion { module, version })
        })
        .collect()
}

fn scope() -> ProductScope {
    ProductScope::new("modules-org", "postgres", "integration").expect("scope")
}

/// Starts one execution and finishes it.
async fn run_execution(storage: &PostgresStorage, id: &str) -> ExecutionRef {
    let execution = ExecutionRef::new(id, "run-0").expect("execution");
    let context = test_context(&scope(), &execution);
    let view = execution_view(&execution, scope());
    storage
        .start(&context, StartRequest::new(view.clone(), Vec::new()))
        .await
        .expect("start execution");
    commit_status(
        storage,
        &context,
        &view,
        &execution,
        WorkflowStatus::Succeeded,
        "finish",
    )
    .await;
    execution
}

#[tokio::test]
async fn each_base_installs_only_the_tables_of_its_modules() {
    // Arrange
    let Some(server) = Server::start().await else {
        return;
    };
    let selections = [
        ("minimal", PostgresBase::Minimal.modules(), 19),
        ("standard", PostgresBase::Standard.modules(), 29),
        ("complete", PostgresModuleSet::all(), 75),
    ];

    for (name, modules, count) in selections {
        let storage = server.empty_database(name, modules).await;

        // Act
        let report = storage.migrate_schema().await.expect("install base");
        let ready = storage.verify_ready().await.expect("verify base");
        let installed = tables(&storage).await;

        // Assert
        assert_eq!(installed, declared_tables(modules), "{name}");
        assert_eq!(installed.len(), count, "{name}");
        assert_eq!(report.previous, []);
        assert_eq!(report.applied, every_version(modules.iter()));
        assert_eq!(ready.installed, report.current);
        storage.pool().close().await;
    }
}

#[tokio::test]
async fn each_module_is_added_to_a_minimal_database_that_keeps_its_data() {
    // Arrange
    let Some(server) = Server::start().await else {
        return;
    };
    let minimal = PostgresBase::Minimal.modules();
    let optional = PostgresModule::ALL
        .iter()
        .copied()
        .filter(|module| !minimal.contains(*module));

    for module in optional {
        let name = format!("with_{}", module.name().replace('-', "_"));
        let before = server.empty_database(&name, minimal).await;
        before.migrate_schema().await.expect("install minimal base");
        let execution = run_execution(&before, "kept").await;
        let selected = minimal.with(module);
        let after = server.connect(&name, selected).await;

        // Act
        let missing = after.verify_ready().await;
        let report = after.migrate_schema().await.expect("add module");
        let ready = after.verify_ready().await;
        let kept = after
            .load(&test_context(&scope(), &execution), &execution)
            .await
            .expect("load execution");

        // Assert
        assert!(
            matches!(missing, Err(PostgresStorageError::MissingModule { .. })),
            "{name}"
        );
        assert_eq!(
            report.applied,
            every_version(selected.iter().filter(|item| !minimal.contains(*item))),
            "{name}"
        );
        assert_eq!(tables(&after).await, declared_tables(selected), "{name}");
        assert!(ready.is_ok(), "{name}");
        assert_eq!(
            kept.map(|view| view.status),
            Some(WorkflowStatus::Succeeded),
            "{name}"
        );
        before.pool().close().await;
        after.pool().close().await;
    }
}

#[tokio::test]
async fn a_host_indexes_executions_when_another_host_installed_visibility() {
    // Arrange
    let Some(server) = Server::start().await else {
        return;
    };
    let minimal = server
        .empty_database("shared", PostgresBase::Minimal.modules())
        .await;
    minimal.migrate_schema().await.expect("install base");
    run_execution(&minimal, "before-visibility").await;
    let searching = server
        .connect(
            "shared",
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Visibility),
        )
        .await;
    searching.migrate_schema().await.expect("add visibility");
    let indexer = PostgresVisibilityIndexer::new(searching.clone(), VisibilityOptions::default())
        .expect("visibility indexer");
    indexer
        .set_scope_enabled(&scope(), true, Utc::now())
        .await
        .expect("enable visibility");

    // Act
    let restarted = server
        .connect("shared", PostgresBase::Minimal.modules())
        .await;
    let ready = restarted
        .verify_ready()
        .await
        .expect("verify shared schema");
    run_execution(&restarted, "after-visibility").await;
    let queued = sqlx::query_scalar::<_, String>(
        "SELECT DISTINCT execution_id FROM flektor_visibility_index_updates
         ORDER BY execution_id",
    )
    .fetch_all(searching.pool())
    .await
    .expect("read index updates");

    // Assert
    assert!(
        ready
            .installed
            .iter()
            .any(|installed| installed.module == PostgresModule::Visibility)
    );
    assert!(queued.contains(&"after-visibility".to_owned()));
}

#[tokio::test]
async fn a_running_host_keeps_an_execution_that_another_host_archived() {
    // Arrange
    let Some(server) = Server::start().await else {
        return;
    };
    let running = server
        .empty_database("purge", PostgresBase::Minimal.modules())
        .await;
    running.migrate_schema().await.expect("install base");
    running.verify_ready().await.expect("start Host");
    let archived = run_execution(&running, "archived").await;
    let expired = run_execution(&running, "expired").await;
    let retaining = server
        .connect(
            "purge",
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Retention),
        )
        .await;
    retaining.migrate_schema().await.expect("add retention");
    sqlx::query(
        "INSERT INTO flektor_archives
         (organization_id, project_id, environment, execution_id, run_id, archive_id, state,
          revision, fence, manifest_digest, manifest_json, manifest_artifact_json, read_point,
          updated_at, created_at, archived_at, last_verified_at)
         VALUES ($1, $2, $3, $4, $5, 'archive', 'archived', 1, 1, 'digest', '{}'::jsonb,
                 '{}'::jsonb, 0, now(), now(), now(), now())",
    )
    .bind(&scope().organization_id)
    .bind(&scope().project_id)
    .bind(&scope().environment)
    .bind(archived.execution_id.as_str())
    .bind(archived.run_id.as_str())
    .execute(retaining.pool())
    .await
    .expect("record archive");

    // Act
    let refused = running
        .purge_execution(
            &test_context(&scope(), &archived),
            &archived,
            PurgeScope::Everything,
        )
        .await;
    let purged = running
        .purge_execution(
            &test_context(&scope(), &expired),
            &expired,
            PurgeScope::Everything,
        )
        .await
        .expect("purge an execution without an archive");

    // Assert
    assert!(matches!(refused, Err(CoreError::RetentionViolation { .. })));
    assert!(purged.metadata_removed);
    assert!(
        running
            .load(&test_context(&scope(), &archived), &archived)
            .await
            .expect("load archived")
            .is_some()
    );
}

#[tokio::test]
async fn startup_reports_each_schema_that_it_cannot_use() {
    // Arrange
    let Some(server) = Server::start().await else {
        return;
    };
    let modules = PostgresBase::Minimal.modules().with(PostgresModule::Locks);
    let storage = server.empty_database("startup", modules).await;

    // Act
    let empty = storage.verify_ready().await;
    storage.migrate_schema().await.expect("install modules");
    let without_promises =
        PostgresPromiseStore::new(storage.clone(), PromiseEscrowKey::new([7; 32])).map(|_| ());
    let with_locks = PostgresLockPort::new(storage.clone()).map(|_| ());
    sqlx::raw_sql(
        "UPDATE flektor_schema_migrations SET checksum = checksum || 'x' WHERE module = 'locks'",
    )
    .execute(storage.pool())
    .await
    .expect("change checksum");
    let changed = storage.verify_ready().await;
    sqlx::raw_sql(
        "UPDATE flektor_schema_migrations SET checksum = rtrim(checksum, 'x')
         WHERE module = 'locks';
         INSERT INTO flektor_schema_migrations
         (module, version, checksum, oldest_reader_version)
         VALUES ('future', 1, 'sha256:future', 1)",
    )
    .execute(storage.pool())
    .await
    .expect("record a future module");
    let unknown = storage.verify_ready().await;
    let unknown_migration = storage.migrate_schema().await;

    // Assert
    assert!(matches!(
        empty,
        Err(PostgresStorageError::MissingModule {
            module: PostgresModule::Core
        })
    ));
    assert!(matches!(
        without_promises,
        Err(PostgresStorageError::MissingModule {
            module: PostgresModule::Promises
        })
    ));
    assert!(with_locks.is_ok());
    assert!(matches!(
        changed,
        Err(PostgresStorageError::SchemaIncompatible)
    ));
    assert!(matches!(unknown, Err(PostgresStorageError::UnknownModule)));
    assert!(matches!(
        unknown_migration,
        Err(PostgresStorageError::UnknownModule)
    ));
}

#[tokio::test]
async fn a_schema_that_a_newer_binary_extended_stays_usable() {
    // Arrange
    let Some(server) = Server::start().await else {
        return;
    };
    let storage = server
        .empty_database("extended", PostgresBase::Minimal.modules())
        .await;
    storage.migrate_schema().await.expect("install modules");
    let latest = PostgresModule::Core.latest_version();
    sqlx::query(
        "INSERT INTO flektor_schema_migrations
         (module, version, checksum, oldest_reader_version)
         VALUES ('core', $1, 'sha256:newer', $2), ('future', 1, 'sha256:future', 0)",
    )
    .bind(latest + 1)
    .bind(latest)
    .execute(storage.pool())
    .await
    .expect("record newer files that keep this version as a reader");

    // Act
    let ready = storage.verify_ready().await;
    let migrated = storage.migrate_schema().await.expect("migrate again");

    // Assert
    assert!(ready.is_ok());
    assert_eq!(migrated.applied, []);
}

#[tokio::test]
async fn concurrent_migrations_apply_each_file_once() {
    // Arrange
    let Some(server) = Server::start().await else {
        return;
    };
    let modules = PostgresModuleSet::all();
    let first = server.empty_database("concurrent", modules).await;
    let second = server.connect("concurrent", modules).await;

    // Act
    let (left, right) = join!(first.migrate_schema(), second.migrate_schema());
    let (left, right) = (left.expect("first run"), right.expect("second run"));
    let repeated = first.migrate_schema().await.expect("repeated run");

    // Assert
    assert_eq!(
        left.applied.len() + right.applied.len(),
        every_version(modules.iter()).len()
    );
    assert_eq!(repeated.applied, []);
    assert_eq!(repeated.previous, repeated.current);
}

#[tokio::test]
async fn a_failed_file_leaves_no_table_and_no_record() {
    // Arrange
    let Some(server) = Server::start().await else {
        return;
    };
    let minimal = PostgresBase::Minimal.modules();
    let storage = server
        .empty_database("failed", minimal.with(PostgresModule::Artifacts))
        .await;
    let last_table = PostgresModule::Artifacts
        .tables()
        .last()
        .expect("module table");
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE TABLE {last_table} (occupied INT)"
    )))
    .execute(storage.pool())
    .await
    .expect("occupy a table name");

    // Act
    let failed = storage.migrate_schema().await;
    let left = tables(&storage).await;
    sqlx::raw_sql(AssertSqlSafe(format!("DROP TABLE {last_table}")))
        .execute(storage.pool())
        .await
        .expect("release the table name");
    let resumed = storage.migrate_schema().await.expect("resume migration");

    // Assert
    assert!(matches!(failed, Err(PostgresStorageError::Migration)));
    let mut expected = declared_tables(minimal);
    expected.insert((*last_table).to_owned());
    assert_eq!(left, expected);
    assert_eq!(resumed.previous, every_version(minimal.iter()));
    assert_eq!(
        resumed.applied,
        every_version([PostgresModule::Artifacts].into_iter())
    );
}

#[tokio::test]
async fn a_schema_from_before_the_first_release_is_reported_and_not_changed() {
    // Arrange
    let Some(server) = Server::start().await else {
        return;
    };
    let storage = server
        .empty_database("earlier", PostgresBase::Standard.modules())
        .await;
    sqlx::raw_sql(
        "CREATE TABLE flektor_schema_migrations (
            version BIGINT PRIMARY KEY,
            checksum TEXT NOT NULL,
            applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
         );
         INSERT INTO flektor_schema_migrations (version, checksum) VALUES (54, 'sha256:earlier');
         CREATE TABLE flektor_executions (execution_id TEXT PRIMARY KEY);
         INSERT INTO flektor_executions VALUES ('kept')",
    )
    .execute(storage.pool())
    .await
    .expect("create earlier schema");
    let before = tables(&storage).await;

    // Act
    let migrated = storage.migrate_schema().await;
    let ready = storage.verify_ready().await;
    let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM flektor_executions")
        .fetch_one(storage.pool())
        .await
        .expect("count executions");

    // Assert
    assert!(matches!(
        migrated,
        Err(PostgresStorageError::SchemaPredatesRelease)
    ));
    assert!(matches!(
        ready,
        Err(PostgresStorageError::SchemaPredatesRelease)
    ));
    assert_eq!(kept, 1);
    assert_eq!(tables(&storage).await, before);
}
