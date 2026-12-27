use crate::domain::error::CoreError;
use crate::durable_record::DurableExecution;
use crate::durable_types::{
    DURABLE_CONTROL_MIGRATION_BARRIER, DURABLE_CONTROL_SCHEMA_VERSION,
    MIN_DURABLE_CONTROL_SCHEMA_VERSION,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use thiserror::Error;

pub type DurableMigrator = fn(DurableExecution) -> Result<DurableExecution, DurableMigrationError>;

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DurableMigrationError {
    #[error("unsupported durable schema version {0}")]
    UnsupportedSchema(u16),
    #[error("durable schema version {0} is below migration barrier {1}")]
    BelowBarrier(u16, u16),
    #[error("no durable migrator is registered for schema version {0}")]
    MissingMigrator(u16),
    #[error("durable migrator for version {from} produced version {actual}; expected {expected}")]
    InvalidStep {
        from: u16,
        expected: u16,
        actual: u16,
    },
    #[error("durable migration registry is invalid: <redacted>")]
    InvalidRegistry(&'static str),
    #[error("durable migration produced an invalid record: <redacted>")]
    InvalidRecord(String),
    #[error("durable migrator failed for version {from}: <redacted>")]
    MigratorFailed { from: u16, message: String },
}

impl From<DurableMigrationError> for CoreError {
    fn from(error: DurableMigrationError) -> Self {
        match error {
            DurableMigrationError::UnsupportedSchema(version)
            | DurableMigrationError::BelowBarrier(version, _) => {
                Self::UnsupportedSchema(i32::from(version))
            }
            other => Self::InvalidCommand {
                reason: other.to_string(),
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableMigrationChange {
    pub path: String,
    pub before: Value,
    pub after: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableMigrationPreview {
    pub from_version: u16,
    pub to_version: u16,
    #[serde(default)]
    pub diff: Vec<DurableMigrationChange>,
    pub can_rollback: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableMigrationReceipt {
    pub execution: DurableExecution,
    pub preview: DurableMigrationPreview,
    pub committed: bool,
}

impl DurableMigrationPreview {
    pub fn is_noop(&self) -> bool {
        self.from_version == self.to_version && self.diff.is_empty()
    }
}

pub struct DurableMigrationPlan {
    preview: DurableMigrationPreview,
    original: DurableExecution,
    migrated: DurableExecution,
}

impl fmt::Debug for DurableMigrationPlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DurableMigrationPlan")
            .field("preview", &self.preview)
            .field("original", &self.original)
            .field("migrated", &self.migrated)
            .finish()
    }
}

impl DurableMigrationPlan {
    pub fn preview(&self) -> &DurableMigrationPreview {
        &self.preview
    }

    pub fn migrated(&self) -> &DurableExecution {
        &self.migrated
    }

    pub fn commit(self) -> DurableExecution {
        self.migrated
    }

    pub fn rollback(self) -> DurableExecution {
        self.original
    }
}

#[derive(Clone)]
pub struct DurableMigrationRegistry {
    minimum_version: u16,
    migration_barrier: u16,
    target_version: u16,
    migrators: BTreeMap<u16, DurableMigrator>,
}

impl fmt::Debug for DurableMigrationRegistry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DurableMigrationRegistry")
            .field("minimum_version", &self.minimum_version)
            .field("migration_barrier", &self.migration_barrier)
            .field("target_version", &self.target_version)
            .field("migrators", &self.migrators.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Default for DurableMigrationRegistry {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: default durable migration registry."
    )]
    fn default() -> Self {
        Self::new(
            MIN_DURABLE_CONTROL_SCHEMA_VERSION,
            DURABLE_CONTROL_MIGRATION_BARRIER,
            DURABLE_CONTROL_SCHEMA_VERSION,
        )
        .expect("default durable migration registry")
    }
}

impl DurableMigrationRegistry {
    pub fn new(
        minimum_version: u16,
        migration_barrier: u16,
        target_version: u16,
    ) -> Result<Self, DurableMigrationError> {
        if minimum_version == 0 {
            return Err(DurableMigrationError::InvalidRegistry(
                "minimum version must be positive",
            ));
        }
        if migration_barrier < minimum_version {
            return Err(DurableMigrationError::InvalidRegistry(
                "migration barrier must not be below the minimum version",
            ));
        }
        if target_version < migration_barrier {
            return Err(DurableMigrationError::InvalidRegistry(
                "target version must not be below the migration barrier",
            ));
        }
        Ok(Self {
            minimum_version,
            migration_barrier,
            target_version,
            migrators: BTreeMap::new(),
        })
    }

    pub fn register(
        mut self,
        from_version: u16,
        migrator: DurableMigrator,
    ) -> Result<Self, DurableMigrationError> {
        if from_version < self.minimum_version || from_version >= self.target_version {
            return Err(DurableMigrationError::InvalidRegistry(
                "migrator source must be within the migration window",
            ));
        }
        if self.migrators.insert(from_version, migrator).is_some() {
            return Err(DurableMigrationError::InvalidRegistry(
                "migrator source is registered more than once",
            ));
        }
        Ok(self)
    }

    pub fn minimum_version(&self) -> u16 {
        self.minimum_version
    }

    pub fn migration_barrier(&self) -> u16 {
        self.migration_barrier
    }

    pub fn target_version(&self) -> u16 {
        self.target_version
    }

    pub fn preview(
        &self,
        record: &DurableExecution,
    ) -> Result<DurableMigrationPreview, DurableMigrationError> {
        Ok(self.plan(record)?.preview)
    }

    pub fn plan(
        &self,
        record: &DurableExecution,
    ) -> Result<DurableMigrationPlan, DurableMigrationError> {
        if record.schema_version < self.minimum_version {
            return Err(DurableMigrationError::UnsupportedSchema(
                record.schema_version,
            ));
        }
        if record.schema_version < self.migration_barrier {
            return Err(DurableMigrationError::BelowBarrier(
                record.schema_version,
                self.migration_barrier,
            ));
        }
        if record.schema_version > self.target_version {
            return Err(DurableMigrationError::UnsupportedSchema(
                record.schema_version,
            ));
        }
        record
            .execution
            .validate()
            .map_err(|error| DurableMigrationError::InvalidRecord(error.to_string()))?;
        let original = record.clone();
        let mut migrated = original.clone();
        while migrated.schema_version < self.target_version {
            let from_version = migrated.schema_version;
            let migrator = self
                .migrators
                .get(&from_version)
                .ok_or(DurableMigrationError::MissingMigrator(from_version))?;
            migrated =
                migrator(migrated).map_err(|error| DurableMigrationError::MigratorFailed {
                    from: from_version,
                    message: error.to_string(),
                })?;
            let expected = from_version.saturating_add(1);
            if migrated.schema_version != expected {
                return Err(DurableMigrationError::InvalidStep {
                    from: from_version,
                    expected,
                    actual: migrated.schema_version,
                });
            }
            migrated
                .execution
                .validate()
                .map_err(|error| DurableMigrationError::InvalidRecord(error.to_string()))?;
        }
        let before = serde_json::to_value(&original)
            .map_err(|error| DurableMigrationError::InvalidRecord(error.to_string()))?;
        let after = serde_json::to_value(&migrated)
            .map_err(|error| DurableMigrationError::InvalidRecord(error.to_string()))?;
        let mut diff = Vec::new();
        diff_values("", &before, &after, &mut diff);
        Ok(DurableMigrationPlan {
            preview: DurableMigrationPreview {
                from_version: original.schema_version,
                to_version: migrated.schema_version,
                diff,
                can_rollback: true,
            },
            original,
            migrated,
        })
    }
}

fn diff_values(
    path: &str,
    before: &Value,
    after: &Value,
    changes: &mut Vec<DurableMigrationChange>,
) {
    if before == after {
        return;
    }
    match (before, after) {
        (Value::Object(before), Value::Object(after)) => {
            let keys = before
                .keys()
                .chain(after.keys())
                .cloned()
                .collect::<BTreeSet<_>>();
            for key in keys {
                let child = format!("{path}/{}", escape_pointer_segment(&key));
                match (before.get(&key), after.get(&key)) {
                    (Some(before), Some(after)) => diff_values(&child, before, after, changes),
                    (Some(before), None) => changes.push(DurableMigrationChange {
                        path: child,
                        before: before.clone(),
                        after: Value::Null,
                    }),
                    (None, Some(after)) => changes.push(DurableMigrationChange {
                        path: child,
                        before: Value::Null,
                        after: after.clone(),
                    }),
                    (None, None) => {}
                }
            }
        }
        _ => changes.push(DurableMigrationChange {
            path: if path.is_empty() {
                "/".into()
            } else {
                path.into()
            },
            before: before.clone(),
            after: after.clone(),
        }),
    }
}

fn escape_pointer_segment(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use crate::durable_migration::{
        DurableMigrationError, DurableMigrationRegistry, DurableMigrator,
    };
    use crate::durable_record::DurableExecution;
    use serde_json::json;

    fn record() -> DurableExecution {
        DurableExecution::new(
            ExecutionRef::new("migration", "run-0").expect("execution"),
            "orders",
            "1.0.0",
            json!({"input": true}),
            json!({}),
            json!({}),
            json!({}),
        )
        .expect("record")
    }

    fn v1_to_v2(mut record: DurableExecution) -> Result<DurableExecution, DurableMigrationError> {
        record.schema_version = 2;
        record.metadata = json!({"migrated": true});
        Ok(record)
    }

    fn v2_to_v3(mut record: DurableExecution) -> Result<DurableExecution, DurableMigrationError> {
        record.schema_version = 3;
        Ok(record)
    }

    fn registry() -> DurableMigrationRegistry {
        DurableMigrationRegistry::new(1, 1, 2)
            .expect("registry")
            .register(1, v1_to_v2 as DurableMigrator)
            .expect("migrator")
    }

    #[test]
    fn preview_reports_exact_changes_and_rollback_does_not_mutate_the_record() {
        let current = record();
        let plan = registry().plan(&current).expect("plan");

        let preview = plan.preview().clone();
        let rolled_back = plan.rollback();

        assert_eq!(current.schema_version, 1);
        assert_eq!(
            serde_json::to_value(rolled_back).expect("rollback serialization"),
            serde_json::to_value(current).expect("record serialization")
        );
        assert_eq!(preview.from_version, 1);
        assert_eq!(preview.to_version, 2);
        assert!(preview.can_rollback);
        assert_eq!(
            preview
                .diff
                .iter()
                .map(|change| change.path.as_str())
                .collect::<Vec<_>>(),
            vec!["/metadata/migrated", "/schemaVersion"]
        );
    }

    #[test]
    fn applying_the_chain_to_the_target_is_a_noop() {
        let migrated = registry().plan(&record()).expect("plan").commit();
        let preview = registry().preview(&migrated).expect("preview");

        assert!(preview.is_noop());
        assert!(preview.diff.is_empty());
    }

    #[test]
    fn versions_below_the_minimum_or_barrier_are_rejected() {
        let mut below_minimum = record();
        below_minimum.schema_version = 0;
        let mut below_barrier = record();
        below_barrier.schema_version = 1;
        let registry = DurableMigrationRegistry::new(1, 2, 3)
            .expect("registry")
            .register(1, v1_to_v2)
            .expect("first migrator")
            .register(2, v2_to_v3)
            .expect("second migrator");

        let minimum_error = registry.preview(&below_minimum).expect_err("minimum error");
        let barrier_error = registry.preview(&below_barrier).expect_err("barrier error");

        assert_eq!(minimum_error, DurableMigrationError::UnsupportedSchema(0));
        assert_eq!(barrier_error, DurableMigrationError::BelowBarrier(1, 2));
    }

    #[test]
    fn invalid_migrator_output_is_rejected() {
        fn wrong_version(
            mut record: DurableExecution,
        ) -> Result<DurableExecution, DurableMigrationError> {
            record.schema_version = 7;
            Ok(record)
        }

        let registry = DurableMigrationRegistry::new(1, 1, 2)
            .expect("registry")
            .register(1, wrong_version)
            .expect("migrator");

        let error = registry.preview(&record()).expect_err("invalid step");

        assert_eq!(
            error,
            DurableMigrationError::InvalidStep {
                from: 1,
                expected: 2,
                actual: 7,
            }
        );
    }

    #[test]
    fn committed_schema_fixture_and_identity_pair_are_valid() {
        let fixture: DurableExecution = serde_json::from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/durable-schema-v1.json"
        ))
        .expect("durable fixture");
        let pair: serde_json::Value = serde_json::from_str(include_str!(
            "../../../contracts/1.0.0/fixtures/durable-schema-v1-to-v1.json"
        ))
        .expect("migration pair");
        let preview = DurableMigrationRegistry::default()
            .preview(&fixture)
            .expect("identity preview");

        assert_eq!(fixture.schema_version, 1);
        assert!(preview.is_noop());
        assert_eq!(pair["fromVersion"], 1);
        assert_eq!(pair["toVersion"], 1);
        assert_eq!(pair["before"], pair["after"]);
    }
}
