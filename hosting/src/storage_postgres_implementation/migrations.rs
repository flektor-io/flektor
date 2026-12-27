use std::collections::BTreeMap;

use sha2::{Digest, Sha256};
use sqlx::types::Json;
use sqlx::{Connection, PgConnection, PgPool, Postgres, Transaction};

use crate::storage_postgres_implementation::modules::ModuleMigration;
use crate::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresModuleSet, PostgresStorageError,
};

const MIGRATION_LOCK_ID: i64 = 0x464c_454b_544f_5250;

/// Installs, inspects, and verifies the schema modules of one database.
#[derive(Clone)]
pub struct PostgresMigrator {
    pool: PgPool,
    modules: PostgresModuleSet,
}

/// One schema version of one module.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModuleVersion {
    pub module: PostgresModule,
    pub version: i64,
}

/// The result of a migration, in dependency order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationReport {
    /// Installed versions before the migration.
    pub previous: Vec<ModuleVersion>,
    /// Installed versions after the migration.
    pub current: Vec<ModuleVersion>,
    /// Schema files that this migration applied.
    pub applied: Vec<ModuleVersion>,
}

/// The installed modules of a schema that is ready for use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaStatus {
    pub installed: Vec<ModuleVersion>,
    pub checksums_valid: bool,
    pub privileges_valid: bool,
}

/// The installed modules and the schema files that a migration would apply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationStatus {
    pub installed: Vec<ModuleVersion>,
    pub pending: Vec<ModuleVersion>,
    pub checksums_valid: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupConsistencyPoint {
    pub backup_id: String,
    pub wal_lsn: String,
    pub installed: Vec<ModuleVersion>,
}

/// One schema file that a database recorded.
struct RecordedFile {
    checksum: String,
    oldest_reader: i64,
}

/// The schema files that a database recorded, by module name and version.
///
/// A newer binary can record files and modules that this binary does not have.
#[derive(Default)]
struct InstalledSchema {
    files: BTreeMap<String, BTreeMap<i64, RecordedFile>>,
}

impl InstalledSchema {
    /// Reads the record, or returns `None` when the database has no Flektor schema.
    async fn read_on(connection: &mut PgConnection) -> Result<Option<Self>, PostgresStorageError> {
        let has_release_columns = sqlx::query_scalar::<_, Option<bool>>(
            "SELECT CASE WHEN to_regclass('flektor_schema_migrations') IS NULL THEN NULL
                    ELSE (
                        SELECT count(*) = 2 FROM pg_attribute
                        WHERE attrelid = to_regclass('flektor_schema_migrations')
                          AND attname IN ('module', 'oldest_reader_version') AND NOT attisdropped)
                    END",
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        match has_release_columns {
            None => return Ok(None),
            Some(false) => return Err(PostgresStorageError::SchemaPredatesRelease),
            Some(true) => {}
        }
        let rows = sqlx::query_as::<_, (String, i64, String, i64)>(
            "SELECT module, version, checksum, oldest_reader_version FROM flektor_schema_migrations",
        )
        .fetch_all(&mut *connection)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let mut schema = Self::default();
        for (module, version, checksum, oldest_reader) in rows {
            if oldest_reader > 0 && module.parse::<PostgresModule>().is_err() {
                return Err(PostgresStorageError::UnknownModule);
            }
            schema.files.entry(module).or_default().insert(
                version,
                RecordedFile {
                    checksum,
                    oldest_reader,
                },
            );
        }
        Ok(Some(schema))
    }

    fn contains(&self, module: PostgresModule) -> bool {
        self.files.contains_key(module.name())
    }

    /// Returns the installed modules that this binary knows.
    fn modules(&self) -> PostgresModuleSet {
        PostgresModuleSet::default().with_all(
            PostgresModule::ALL
                .iter()
                .copied()
                .filter(|module| self.contains(*module)),
        )
    }

    fn version(&self, module: PostgresModule) -> i64 {
        self.files
            .get(module.name())
            .and_then(|files| files.keys().next_back().copied())
            .unwrap_or_default()
    }

    /// Returns the installed version of each known module in dependency order.
    fn versions(&self) -> Vec<ModuleVersion> {
        PostgresModule::ALL
            .iter()
            .copied()
            .filter(|module| self.contains(*module))
            .map(|module| ModuleVersion {
                module,
                version: self.version(module),
            })
            .collect()
    }

    /// Returns the schema files of `modules` that are not installed, in dependency order.
    fn pending(
        &self,
        modules: PostgresModuleSet,
    ) -> impl Iterator<Item = (PostgresModule, &'static ModuleMigration)> {
        modules.iter().flat_map(move |module| {
            let installed = self.version(module);
            module
                .migrations()
                .iter()
                .filter(move |migration| migration.version > installed)
                .map(move |migration| (module, migration))
        })
    }

    /// Requires that this binary can use the recorded schema.
    ///
    /// Files up to the newest version that this binary has must be its own files, with the same
    /// contents. A newer file is accepted only when it declares that this version can still use it.
    fn verify_compatibility(&self) -> Result<(), PostgresStorageError> {
        for (name, files) in &self.files {
            let module = name.parse::<PostgresModule>().ok();
            let latest = module.map_or(0, PostgresModule::latest_version);
            if files
                .range(latest + 1..)
                .any(|(_, file)| file.oldest_reader > latest)
            {
                return Err(PostgresStorageError::SchemaIncompatible);
            }
            let Some(module) = module else {
                continue;
            };
            let installed = self.version(module);
            let expected = module
                .migrations()
                .iter()
                .filter(|migration| migration.version <= installed)
                .map(|migration| (migration.version, migration.checksum()));
            let recorded = files
                .range(..=latest)
                .map(|(version, file)| (*version, file.checksum.clone()));
            if !expected.eq(recorded) {
                return Err(PostgresStorageError::SchemaIncompatible);
            }
        }
        Ok(())
    }

    /// Reports whether this binary can use every module version of a backup point.
    ///
    /// Call it only after `verify_compatibility`: a newer version counts when the database records
    /// the same file.
    fn supports_record(&self, record: &BTreeMap<String, i64>) -> bool {
        record.iter().all(|(name, version)| {
            let latest = name
                .parse::<PostgresModule>()
                .map_or(0, PostgresModule::latest_version);
            *version <= latest
                || self
                    .files
                    .get(name)
                    .is_some_and(|files| files.contains_key(version))
        })
    }
}

impl ModuleMigration {
    fn checksum(&self) -> String {
        format!(
            "sha256:{}",
            hex::encode(Sha256::digest(self.source.as_bytes()))
        )
    }
}

impl ModuleVersion {
    /// Encodes installed versions as the object that a backup point stores.
    fn to_record(versions: &[Self]) -> BTreeMap<String, i64> {
        versions
            .iter()
            .map(|item| (item.module.name().to_owned(), item.version))
            .collect()
    }
}

impl PostgresMigrator {
    /// Creates a migrator for the standard base.
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            modules: PostgresBase::default().modules(),
        }
    }

    /// Selects the modules that this migrator installs and requires.
    #[must_use]
    pub fn with_modules(mut self, modules: PostgresModuleSet) -> Self {
        self.modules = modules;
        self
    }

    /// Installs the selected modules and updates every module that is already installed.
    ///
    /// A module that is installed but not selected keeps its tables and its data.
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
        let schema = match InstalledSchema::read_on(connection).await? {
            Some(schema) => schema,
            None => {
                sqlx::raw_sql(
                    "CREATE TABLE flektor_schema_migrations (
                        module TEXT NOT NULL,
                        version BIGINT NOT NULL,
                        checksum TEXT NOT NULL,
                        oldest_reader_version BIGINT NOT NULL
                            CHECK (oldest_reader_version BETWEEN 0 AND version),
                        applied_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        PRIMARY KEY (module, version)
                    )",
                )
                .execute(&mut *connection)
                .await
                .map_err(|_| PostgresStorageError::Migration)?;
                InstalledSchema::default()
            }
        };
        schema.verify_compatibility()?;
        let modules = self.modules.with_all(schema.modules().iter());
        let mut applied = Vec::new();
        for (module, migration) in schema.pending(modules) {
            let mut tx = connection
                .begin()
                .await
                .map_err(PostgresStorageError::from_sqlx)?;
            self.apply_migration(&mut tx, module, migration).await?;
            tx.commit()
                .await
                .map_err(|_| PostgresStorageError::Migration)?;
            applied.push(ModuleVersion {
                module,
                version: migration.version,
            });
        }
        let current = InstalledSchema::read_on(connection)
            .await?
            .ok_or(PostgresStorageError::Migration)?;
        Ok(MigrationReport {
            previous: schema.versions(),
            current: current.versions(),
            applied,
        })
    }

    pub(crate) async fn apply_migration(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        module: PostgresModule,
        migration: &ModuleMigration,
    ) -> Result<(), PostgresStorageError> {
        sqlx::raw_sql(migration.source)
            .execute(&mut **tx)
            .await
            .map_err(|_| PostgresStorageError::Migration)?;
        sqlx::query(
            "INSERT INTO flektor_schema_migrations
             (module, version, checksum, oldest_reader_version)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(module.name())
        .bind(migration.version)
        .bind(migration.checksum())
        .bind(migration.oldest_reader)
        .execute(&mut **tx)
        .await
        .map_err(|_| PostgresStorageError::Migration)?;
        Ok(())
    }

    /// Reads the modules that the database has installed.
    pub(crate) async fn installed_on(
        connection: &mut PgConnection,
    ) -> Result<PostgresModuleSet, PostgresStorageError> {
        InstalledSchema::read_on(connection)
            .await?
            .map(|schema| schema.modules())
            .ok_or(PostgresStorageError::MissingModule {
                module: PostgresModule::Core,
            })
    }

    /// Checks that the selected modules are installed, and that every installed module has the
    /// version, the contents, and the privileges that this binary needs.
    pub async fn verify(&self) -> Result<SchemaStatus, PostgresStorageError> {
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let schema = InstalledSchema::read_on(&mut connection).await?.ok_or(
            PostgresStorageError::MissingModule {
                module: PostgresModule::Core,
            },
        )?;
        schema.verify_compatibility()?;
        let installed = schema.modules();
        if let Some(module) = self.modules.iter().find(|module| !schema.contains(*module)) {
            return Err(PostgresStorageError::MissingModule { module });
        }
        if schema.pending(installed).next().is_some() {
            return Err(PostgresStorageError::SchemaIncompatible);
        }
        let restore_reconciliation_pending = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                SELECT 1 FROM flektor_storage_backup_points
                WHERE restored_at IS NOT NULL AND reconciled_at IS NULL
             )",
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if restore_reconciliation_pending {
            return Err(PostgresStorageError::RestoreReconciliationRequired);
        }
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
        let tables = installed
            .iter()
            .flat_map(PostgresModule::tables)
            .copied()
            .filter(|table| *table != "flektor_schema_migrations")
            .collect::<Vec<_>>();
        let privileges_valid = sqlx::query_scalar::<_, bool>(
            "SELECT has_table_privilege(current_user, 'flektor_schema_migrations', 'SELECT')
                AND bool_and(COALESCE(has_table_privilege(
                        current_user, to_regclass(table_name), 'SELECT,INSERT,UPDATE,DELETE'), false))
             FROM unnest($1::text[]) AS table_name",
        )
        .bind(tables)
        .fetch_one(&mut *connection)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        if !privileges_valid {
            return Err(PostgresStorageError::InsufficientPrivilege);
        }
        Ok(SchemaStatus {
            installed: schema.versions(),
            checksums_valid: true,
            privileges_valid,
        })
    }

    pub async fn status(&self) -> Result<MigrationStatus, PostgresStorageError> {
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let schema = InstalledSchema::read_on(&mut connection)
            .await?
            .unwrap_or_default();
        schema.verify_compatibility()?;
        let modules = self.modules.with_all(schema.modules().iter());
        Ok(MigrationStatus {
            installed: schema.versions(),
            pending: schema
                .pending(modules)
                .map(|(module, migration)| ModuleVersion {
                    module,
                    version: migration.version,
                })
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
        let installed = InstalledSchema::read_on(&mut tx)
            .await?
            .ok_or(PostgresStorageError::MissingModule {
                module: PostgresModule::Core,
            })?
            .versions();
        let wal_lsn = sqlx::query_scalar::<_, String>(
            "INSERT INTO flektor_storage_backup_points
             (backup_id, wal_lsn, module_versions, captured_at)
             VALUES ($1, pg_current_wal_lsn()::text, $2, clock_timestamp())
             RETURNING wal_lsn",
        )
        .bind(backup_id)
        .bind(Json(ModuleVersion::to_record(&installed)))
        .fetch_one(&mut *tx)
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        tx.commit().await.map_err(PostgresStorageError::from_sqlx)?;
        Ok(BackupConsistencyPoint {
            backup_id: backup_id.to_owned(),
            wal_lsn,
            installed,
        })
    }

    pub async fn mark_restore_reconciled(
        &self,
        backup_id: &str,
    ) -> Result<(), PostgresStorageError> {
        self.update_backup_point(
            backup_id,
            "UPDATE flektor_storage_backup_points
             SET reconciled_at = clock_timestamp()
             WHERE backup_id = $1 AND restored_at IS NOT NULL
             RETURNING module_versions",
        )
        .await
    }

    pub async fn mark_restore_pending(&self, backup_id: &str) -> Result<(), PostgresStorageError> {
        self.update_backup_point(
            backup_id,
            "UPDATE flektor_storage_backup_points
             SET restored_at = COALESCE(restored_at, clock_timestamp()), reconciled_at = NULL
             WHERE backup_id = $1
             RETURNING module_versions",
        )
        .await
    }

    /// Updates a backup point only when this binary can use every module version that it has.
    async fn update_backup_point(
        &self,
        backup_id: &str,
        statement: &'static str,
    ) -> Result<(), PostgresStorageError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let record = sqlx::query_scalar::<_, Json<BTreeMap<String, i64>>>(statement)
            .bind(backup_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let schema = InstalledSchema::read_on(&mut tx).await?.ok_or(
            PostgresStorageError::MissingModule {
                module: PostgresModule::Core,
            },
        )?;
        schema.verify_compatibility()?;
        if !record.is_some_and(|record| schema.supports_record(&record.0)) {
            return Err(PostgresStorageError::SchemaIncompatible);
        }
        tx.commit().await.map_err(PostgresStorageError::from_sqlx)
    }
}

#[cfg(all(test, not(flektor_embedded)))]
mod tests {
    use flektor_hosting_testkit::FixturePort;
    use std::collections::BTreeMap;
    use std::env;

    use testcontainers_modules::postgres::Postgres;

    use super::{InstalledSchema, PostgresMigrator, RecordedFile};
    use crate::storage_postgres_implementation::modules::ModuleMigration;
    use crate::storage_postgres_implementation::{
        PostgresModule, PostgresOptions, PostgresStorage, PostgresStorageError, PostgresTls,
        TlsMode,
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
                PostgresModule::Core,
                &ModuleMigration {
                    version: 90_001,
                    oldest_reader: 90_001,
                    source: "CREATE TABLE flektor_rollback_probe (id integer); SELECT 1 / 0;",
                },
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

    /// A record with the files of this binary and then `newer`, as `(module, version, oldest)`.
    fn schema_with(newer: &[(&str, i64, i64)]) -> InstalledSchema {
        let mut schema = InstalledSchema::default();
        for module in PostgresModule::ALL {
            for migration in module.migrations() {
                schema
                    .files
                    .entry(module.name().to_owned())
                    .or_default()
                    .insert(
                        migration.version,
                        RecordedFile {
                            checksum: migration.checksum(),
                            oldest_reader: migration.oldest_reader,
                        },
                    );
            }
        }
        for (module, version, oldest_reader) in newer {
            schema
                .files
                .entry((*module).to_owned())
                .or_default()
                .insert(
                    *version,
                    RecordedFile {
                        checksum: "sha256:newer".into(),
                        oldest_reader: *oldest_reader,
                    },
                );
        }
        schema
    }

    #[test]
    fn newer_files_that_keep_this_binary_as_a_reader_are_accepted() {
        // Arrange
        let latest = PostgresModule::Core.latest_version();
        let schema = schema_with(&[
            ("core", latest + 1, latest),
            ("core", latest + 2, latest),
            ("future", 1, 0),
        ]);

        // Act
        let result = schema.verify_compatibility();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn a_newer_file_that_breaks_this_binary_is_rejected() {
        // Arrange
        let latest = PostgresModule::Core.latest_version();
        let breaking = [
            vec![("core", latest + 1, latest + 1)],
            vec![
                ("core", latest + 1, latest + 1),
                ("core", latest + 2, latest + 1),
            ],
            vec![("future", 1, 1)],
        ];

        for newer in breaking {
            // Act
            let result = schema_with(&newer).verify_compatibility();

            // Assert
            assert!(
                matches!(result, Err(PostgresStorageError::SchemaIncompatible)),
                "{newer:?}"
            );
        }
    }

    #[test]
    fn a_backup_point_can_name_a_newer_version_only_when_the_database_records_it() {
        // Arrange
        let latest = PostgresModule::Core.latest_version();
        let schema = schema_with(&[("core", latest + 1, latest), ("future", 1, 0)]);
        let recorded = BTreeMap::from([("core".to_owned(), latest + 1), ("future".to_owned(), 1)]);
        let unrecorded = BTreeMap::from([("core".to_owned(), latest + 2)]);

        // Act and assert
        assert!(schema.supports_record(&recorded));
        assert!(!schema.supports_record(&unrecorded));
    }

    #[test]
    fn every_file_declares_an_oldest_reader_that_is_not_newer_than_itself() {
        for module in PostgresModule::ALL {
            for migration in module.migrations() {
                assert!(
                    (0..=migration.version).contains(&migration.oldest_reader),
                    "{module} version {}",
                    migration.version
                );
            }
        }
    }
}
