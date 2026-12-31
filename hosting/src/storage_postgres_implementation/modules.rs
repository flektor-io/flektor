use std::fmt::{Display, Formatter, Result as FmtResult};
use std::str::FromStr;

use crate::storage_postgres_implementation::PostgresStorageError;

/// One immutable schema file of a module.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ModuleMigration {
    pub(crate) version: i64,
    /// The oldest module version that a binary can have and still use a database with this file.
    /// It equals `version` when the file breaks earlier binaries. Zero means that a binary without
    /// the module can ignore it.
    pub(crate) oldest_reader: i64,
    pub(crate) source: &'static str,
}

/// Declares the modules in dependency order: each module comes after the modules that it requires.
macro_rules! postgres_modules {
    ($($(#[$documentation:meta])* $variant:ident {
        name: $name:literal,
        requires: [$($required:ident),*],
        tables: [$($table:literal),* $(,)?],
        migrations: [$($version:literal reads_from $oldest:literal => $file:literal),* $(,)?],
    })*) => {
        /// A group of tables that is installed, versioned, and checked together.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[non_exhaustive]
        pub enum PostgresModule {
            $($(#[$documentation])* $variant,)*
        }

        impl PostgresModule {
            /// Every module, each one after the modules that it requires.
            pub const ALL: &'static [Self] = &[$(Self::$variant),*];

            /// Returns the name that configuration, the CLI, and the database use.
            #[must_use]
            pub const fn name(self) -> &'static str {
                match self { $(Self::$variant => $name,)* }
            }

            /// Returns the modules that must be installed before this one.
            #[must_use]
            pub const fn requires(self) -> &'static [Self] {
                match self { $(Self::$variant => &[$(Self::$required),*],)* }
            }

            /// Returns the tables that belong to this module.
            #[must_use]
            pub const fn tables(self) -> &'static [&'static str] {
                match self { $(Self::$variant => &[$($table),*],)* }
            }

            pub(crate) const fn migrations(self) -> &'static [ModuleMigration] {
                match self {
                    $(Self::$variant => &[$(ModuleMigration {
                        version: $version,
                        oldest_reader: $oldest,
                        source: include_str!($file),
                    }),*],)*
                }
            }
        }
    };
}

postgres_modules! {
    /// Executions, journal, claims, job outbox, receipts, and schema control. Always installed.
    Core {
        name: "core",
        requires: [],
        tables: [
            "flektor_schema_migrations",
            "flektor_executions",
            "flektor_execution_events",
            "flektor_execution_idempotency",
            "flektor_execution_fence_counters",
            "flektor_execution_messages",
            "flektor_node_claims",
            "flektor_scoped_control_receipts",
            "flektor_internal_job_outbox",
            "flektor_flow_control_releases",
            "flektor_command_receipts",
            "flektor_migration_receipts",
            "flektor_storage_backup_points",
            "flektor_circuit_breaker_admissions",
            "flektor_external_execution_journal",
        ],
        migrations: [1 reads_from 1 => "../migrations/core/0001_baseline.sql"],
    }
    /// Key-value state, which flow control and tenant policies also use.
    State {
        name: "state",
        requires: [Core],
        tables: [
            "flektor_state_scopes",
            "flektor_state_entries",
        ],
        migrations: [1 reads_from 1 => "../migrations/state/0001_baseline.sql"],
    }
    /// Waits and one-time dispatch.
    Timers {
        name: "timers",
        requires: [Core],
        tables: [
            "flektor_durable_timers",
            "flektor_durable_schedules",
        ],
        migrations: [1 reads_from 1 => "../migrations/timers/0001_baseline.sql"],
    }
    /// Engine membership and worker activations.
    Cluster {
        name: "cluster",
        requires: [Core],
        tables: [
            "flektor_engine_membership",
            "flektor_engine_membership_epoch",
            "flektor_durable_activations",
        ],
        migrations: [1 reads_from 1 => "../migrations/cluster/0001_baseline.sql"],
    }
    /// Source bindings, ingress events, and wakes.
    Events {
        name: "events",
        requires: [Core],
        tables: [
            "flektor_source_bindings",
            "flektor_event_ingress_events",
            "flektor_event_ingress_wakes",
        ],
        migrations: [1 reads_from 1 => "../migrations/events/0001_baseline.sql"],
    }
    /// Workflow versions, tags, and history.
    Registry {
        name: "registry",
        requires: [Core],
        tables: [
            "flektor_workflow_registry",
            "flektor_workflow_registry_revisions",
            "flektor_workflow_registry_tags",
            "flektor_workflow_registry_tag_history",
        ],
        migrations: [1 reads_from 1 => "../migrations/registry/0001_baseline.sql"],
    }
    /// Promises, compositions, callbacks, and awakeable tokens.
    Promises {
        name: "promises",
        requires: [Core],
        tables: [
            "flektor_promises",
            "flektor_promise_audit",
            "flektor_promise_callback_receipts",
            "flektor_promise_composition_leaves",
            "flektor_promise_compositions",
            "flektor_promise_wake_outbox",
            "flektor_awakeable_token_escrow",
        ],
        migrations: [1 reads_from 1 => "../migrations/promises/0001_baseline.sql"],
    }
    /// Blob references, object catalog, and S3 records.
    Artifacts {
        name: "artifacts",
        requires: [Core],
        tables: [
            "flektor_blob_refs",
            "flektor_blob_upload_outbox",
            "flektor_object_catalog_entries",
            "flektor_s3_artifact_pins",
            "flektor_s3_artifact_uploads",
            "flektor_s3_artifacts",
            "flektor_s3_snapshots",
        ],
        migrations: [1 reads_from 1 => "../migrations/artifacts/0001_baseline.sql"],
    }
    /// Search index of executions.
    Visibility {
        name: "visibility",
        requires: [Core],
        tables: [
            "flektor_execution_index",
            "flektor_visibility_attribute_schemas",
            "flektor_visibility_index_updates",
            "flektor_visibility_scopes",
        ],
        migrations: [1 reads_from 1 => "../migrations/visibility/0001_baseline.sql"],
    }
    /// Retention policies, archives, and holds.
    Retention {
        name: "retention",
        requires: [Core],
        tables: [
            "flektor_archives",
            "flektor_archive_read_leases",
            "flektor_retention_holds",
            "flektor_scope_retention_policies",
        ],
        migrations: [1 reads_from 1 => "../migrations/retention/0001_baseline.sql"],
    }
    /// Batch recovery previews and ledger.
    Batch {
        name: "batch",
        requires: [Core, Visibility, Retention],
        tables: [
            "flektor_batch_recovery_audit_events",
            "flektor_batch_recovery_batch_items",
            "flektor_batch_recovery_batches",
            "flektor_batch_recovery_commands",
            "flektor_batch_recovery_preview_items",
            "flektor_batch_recovery_previews",
        ],
        migrations: [1 reads_from 1 => "../migrations/batch/0001_baseline.sql"],
    }
    /// Worker builds, placement, and rollouts.
    Deployments {
        name: "deployments",
        requires: [Core, Cluster],
        tables: [
            "flektor_deployments",
            "flektor_deployment_builds",
            "flektor_deployment_workers",
            "flektor_rollout_policies",
            "flektor_worker_placements",
        ],
        migrations: [1 reads_from 1 => "../migrations/deployments/0001_baseline.sql"],
    }
    /// Recurring workflows.
    Schedules {
        name: "schedules",
        requires: [Core],
        tables: [
            "flektor_workflow_schedules",
            "flektor_workflow_schedule_occurrences",
            "flektor_workflow_schedule_occurrence_commands",
            "flektor_workflow_schedule_occurrence_command_items",
            "flektor_workflow_schedule_audit",
        ],
        migrations: [
            1 reads_from 1 => "../migrations/schedules/0001_baseline.sql",
            2 reads_from 2 => "../migrations/schedules/0002_audit.sql",
        ],
    }
    /// Resource locks and waiters.
    Locks {
        name: "locks",
        requires: [Core],
        tables: [
            "flektor_resource_locks",
            "flektor_lock_waiters",
        ],
        migrations: [1 reads_from 1 => "../migrations/locks/0001_baseline.sql"],
    }
    /// Virtual queues.
    Queues {
        name: "queues",
        requires: [Core],
        tables: [
            "flektor_vqueues",
            "flektor_vqueue_items",
        ],
        migrations: [1 reads_from 1 => "../migrations/queues/0001_baseline.sql"],
    }
    /// Entities and their command outbox.
    Entities {
        name: "entities",
        requires: [Core],
        tables: [
            "flektor_entities",
            "flektor_entity_command_outbox",
        ],
        migrations: [1 reads_from 1 => "../migrations/entities/0001_baseline.sql"],
    }
    /// Human tasks.
    HumanTasks {
        name: "human-tasks",
        requires: [Core],
        tables: [
            "flektor_human_tasks",
        ],
        migrations: [1 reads_from 1 => "../migrations/human-tasks/0001_baseline.sql"],
    }
    /// Quarantined ingress payloads.
    Quarantine {
        name: "quarantine",
        requires: [Core],
        tables: [
            "flektor_quarantined_ingress",
        ],
        migrations: [1 reads_from 1 => "../migrations/quarantine/0001_baseline.sql"],
    }
    /// Append-only business audit.
    Audit {
        name: "audit",
        requires: [Core],
        tables: [
            "flektor_audit_events",
            "flektor_audit_keys",
            "flektor_audit_sequences",
        ],
        migrations: [1 reads_from 1 => "../migrations/audit/0001_baseline.sql"],
    }
}

impl PostgresModule {
    /// Returns the newest schema version that this binary has for the module.
    #[must_use]
    pub fn latest_version(self) -> i64 {
        self.migrations()
            .iter()
            .map(|migration| migration.version)
            .max()
            .unwrap_or_default()
    }

    const fn bit(self) -> u32 {
        1 << self as u32
    }
}

impl Display for PostgresModule {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.name())
    }
}

impl FromStr for PostgresModule {
    type Err = PostgresStorageError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .iter()
            .copied()
            .find(|module| module.name() == value)
            .ok_or(PostgresStorageError::InvalidOption { name: "modules" })
    }
}

/// The modules that an installation starts from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum PostgresBase {
    /// Everything that the SDK connects.
    #[default]
    Standard,
    /// One process without remote workers, durable event ingress, or a durable workflow registry.
    Minimal,
}

impl PostgresBase {
    /// Returns the modules of the base.
    #[must_use]
    pub fn modules(self) -> PostgresModuleSet {
        let minimal = PostgresModuleSet::default()
            .with(PostgresModule::State)
            .with(PostgresModule::Timers);
        match self {
            Self::Minimal => minimal,
            Self::Standard => minimal
                .with(PostgresModule::Cluster)
                .with(PostgresModule::Events)
                .with(PostgresModule::Registry),
        }
    }
}

impl FromStr for PostgresBase {
    type Err = PostgresStorageError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "standard" => Ok(Self::Standard),
            "minimal" => Ok(Self::Minimal),
            _ => Err(PostgresStorageError::InvalidOption { name: "base" }),
        }
    }
}

/// A set of modules that always contains the requirements of its members.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PostgresModuleSet(u32);

impl Default for PostgresModuleSet {
    /// Returns the set with only [`PostgresModule::Core`].
    fn default() -> Self {
        Self(PostgresModule::Core.bit())
    }
}

impl PostgresModuleSet {
    /// Returns the set of every module.
    #[must_use]
    pub fn all() -> Self {
        Self::default().with_all(PostgresModule::ALL.iter().copied())
    }

    /// Adds a module and the modules that it requires.
    #[must_use]
    pub fn with(self, module: PostgresModule) -> Self {
        let set = Self(self.0 | module.bit());
        set.with_all(
            module
                .requires()
                .iter()
                .copied()
                .filter(|required| !set.contains(*required)),
        )
    }

    /// Adds several modules and the modules that they require.
    #[must_use]
    pub fn with_all(self, modules: impl IntoIterator<Item = PostgresModule>) -> Self {
        modules.into_iter().fold(self, Self::with)
    }

    /// Reports whether the set contains a module.
    #[must_use]
    pub const fn contains(self, module: PostgresModule) -> bool {
        self.0 & module.bit() != 0
    }

    /// Returns the modules, each one after the modules that it requires.
    pub fn iter(self) -> impl Iterator<Item = PostgresModule> {
        PostgresModule::ALL
            .iter()
            .copied()
            .filter(move |module| self.contains(*module))
    }

    pub(crate) const fn bits(self) -> u32 {
        self.0
    }

    /// Restores a set from [`Self::bits`]. Zero means that no set was stored.
    pub(crate) const fn from_bits(bits: u32) -> Option<Self> {
        if bits == 0 { None } else { Some(Self(bits)) }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use crate::storage_postgres_implementation::{
        PostgresBase, PostgresModule, PostgresModuleSet, PostgresStorageError,
    };

    /// Returns the SQL statements of a module without comments.
    fn statements(module: PostgresModule) -> Vec<String> {
        module
            .migrations()
            .iter()
            .flat_map(|migration| {
                migration
                    .source
                    .lines()
                    .filter(|line| !line.trim_start().starts_with("--"))
                    .collect::<Vec<_>>()
                    .join("\n")
                    .split(';')
                    .map(|statement| statement.trim().to_owned())
                    .filter(|statement| !statement.is_empty())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn words_after<'a>(statement: &'a str, keyword: &str) -> Vec<&'a str> {
        statement
            .split(keyword)
            .skip(1)
            .filter_map(|rest| rest.split_whitespace().next())
            .collect()
    }

    fn table_count(modules: PostgresModuleSet) -> usize {
        modules.iter().map(|module| module.tables().len()).sum()
    }

    #[test]
    fn every_table_belongs_to_the_one_module_that_creates_it() {
        // Arrange
        let mut assigned = BTreeSet::new();

        // Act
        let mismatches = PostgresModule::ALL
            .iter()
            .filter(|module| {
                let mut created: BTreeSet<&str> = BTreeSet::new();
                let statements = statements(**module);
                for statement in &statements {
                    created.extend(words_after(statement, "CREATE TABLE "));
                }
                if **module == PostgresModule::Core {
                    created.insert("flektor_schema_migrations");
                }
                let declared: BTreeSet<&str> = module.tables().iter().copied().collect();
                let unique = declared.iter().all(|table| assigned.insert(*table));
                !unique || declared.len() != module.tables().len() || created != declared
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(mismatches.is_empty(), "{mismatches:?}");
        assert_eq!(assigned.len(), 78);
    }

    #[test]
    fn a_baseline_only_creates_tables_and_indexes_and_hides_no_conflict() {
        // Arrange
        // The fencing counter is one row that the store updates and never creates.
        let seed = "INSERT INTO flektor_engine_membership_epoch ";
        // The audit module also installs the triggers that keep its records append-only.
        let baselines = PostgresModule::ALL
            .iter()
            .copied()
            .filter(|module| *module != PostgresModule::Audit)
            .flat_map(statements);

        // Act
        let rejected = baselines
            .filter(|statement| {
                let allowed = [
                    "CREATE TABLE ",
                    "CREATE INDEX ",
                    "CREATE UNIQUE INDEX ",
                    seed,
                ];
                !allowed.iter().any(|start| statement.starts_with(start))
                    || statement.contains("IF NOT EXISTS")
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(rejected.is_empty(), "{rejected:?}");
    }

    #[test]
    fn a_module_references_only_its_own_tables_and_those_that_it_requires() {
        // Arrange
        let reachable = |module: PostgresModule| {
            PostgresModuleSet::default()
                .with(module)
                .iter()
                .flat_map(PostgresModule::tables)
                .copied()
                .collect::<BTreeSet<_>>()
        };

        // Act
        let undeclared = PostgresModule::ALL
            .iter()
            .copied()
            .flat_map(|module| {
                let reachable = reachable(module);
                statements(module)
                    .iter()
                    .flat_map(|statement| words_after(statement, "REFERENCES "))
                    .filter(|table| !reachable.contains(table))
                    .map(|table| (module, table.to_owned()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(undeclared.is_empty(), "{undeclared:?}");
    }

    #[test]
    fn bases_have_the_documented_tables_and_dependencies_are_added() {
        // Arrange
        let minimal = PostgresBase::Minimal.modules();

        // Act
        let batch = minimal.with(PostgresModule::Batch);

        // Assert
        assert_eq!(table_count(minimal), 19);
        assert_eq!(table_count(PostgresBase::default().modules()), 29);
        assert_eq!(table_count(PostgresModuleSet::all()), 78);
        assert!(batch.contains(PostgresModule::Visibility));
        assert!(batch.contains(PostgresModule::Retention));
        assert!(!batch.contains(PostgresModule::Cluster));
    }

    #[test]
    fn module_and_base_names_round_trip_and_unknown_names_are_rejected() {
        // Arrange
        let names = PostgresModule::ALL.iter().map(|module| module.name());

        // Act
        let parsed = names
            .map(str::parse::<PostgresModule>)
            .collect::<Result<Vec<_>, _>>();

        // Assert
        assert_eq!(parsed.expect("known names"), PostgresModule::ALL);
        assert!(matches!(
            "search".parse::<PostgresModule>(),
            Err(PostgresStorageError::InvalidOption { name: "modules" })
        ));
        assert!(matches!(
            "full".parse::<PostgresBase>(),
            Err(PostgresStorageError::InvalidOption { name: "base" })
        ));
    }

    #[test]
    fn required_modules_come_first_in_migration_order() {
        // Arrange
        let mut installed = PostgresModuleSet::default();

        // Act
        let early = PostgresModule::ALL
            .iter()
            .filter(|module| {
                let ready = module
                    .requires()
                    .iter()
                    .all(|item| installed.contains(*item));
                installed = installed.with(**module);
                !ready
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(early.is_empty(), "{early:?}");
    }
}
