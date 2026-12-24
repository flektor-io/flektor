//! Workflow versions, tags, and their registry revision.
//!
//! Every mutation takes the advisory lock of its definition, then the revision row, then the
//! version and tag rows.

use std::collections::BTreeMap;
use std::sync::{MutexGuard, PoisonError};

use crate::storage_postgres_implementation::query_keys::{BindKeys, push_scope};
use crate::storage_postgres_implementation::{
    PostgresMigrator, PostgresModule, PostgresModuleSet, PostgresStorage,
};
use async_trait::async_trait;
use flektor_contracts::domain::context::{NodeContext, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::utils::{Component, Version};
use flektor_contracts::domain::workflow::{
    MAX_WORKFLOW_TAG_HISTORY, MAX_WORKFLOW_VERSION_PAGE_SIZE, ReceiptOutcome, RegistrationDecision,
    RegistryState, SourceBindingRecord, SourceBindingRef, SourceBindingStatus, TagHistoryEntry,
    TagUpdate, VersionDisableUpdate, VersionSelector, VersionStatus, WorkflowRegistryError,
    WorkflowRegistryRecord, WorkflowTagMutation, WorkflowVersionMutation, WorkflowVersionPage,
    WorkflowVersionSummary, WorkflowVersionsQuery, validate_version_tag,
};
use flektor_contracts::ports::{ExecutionWorkflowRegistryStore, OrganizationRegistrationRemoval};
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Postgres, QueryBuilder, Row, types::Json};

const WORKFLOW_VERSION_EXISTS: &str = "SELECT EXISTS (
     SELECT 1 FROM flektor_workflow_registry
     WHERE organization_id = $1 AND project_id = $2 AND environment = $3
       AND definition_id = $4 AND version = $5
 )";
const WORKFLOW_VERSION_DISABLED: &str = "SELECT EXISTS (
     SELECT 1 FROM flektor_workflow_registry
     WHERE organization_id = $1 AND project_id = $2 AND environment = $3
       AND definition_id = $4 AND version = $5 AND disabled_at IS NOT NULL
 )";

impl PostgresStorage {
    /// Counts the registrations of an organization in one table of an installed module.
    async fn count_registrations(
        connection: &mut PgConnection,
        installed: PostgresModuleSet,
        module: PostgresModule,
        statement: &'static str,
        organization_id: &str,
    ) -> Result<usize, CoreError> {
        if !installed.contains(module) {
            return Ok(0);
        }
        let count = sqlx::query_scalar::<_, i64>(statement)
            .bind(organization_id)
            .fetch_one(connection)
            .await
            .map_err(Self::core_sqlx)?;
        usize::try_from(count).map_err(|_| CoreError::ExecutionConflict)
    }

    /// Removes the registrations of an organization from one table of an installed module.
    async fn remove_registrations(
        connection: &mut PgConnection,
        installed: PostgresModuleSet,
        module: PostgresModule,
        statement: &'static str,
        organization_id: &str,
    ) -> Result<usize, CoreError> {
        if !installed.contains(module) {
            return Ok(0);
        }
        let removed = sqlx::query(statement)
            .bind(organization_id)
            .execute(connection)
            .await
            .map_err(Self::core_sqlx)?;
        usize::try_from(removed.rows_affected()).map_err(|_| CoreError::ExecutionConflict)
    }

    /// Reports whether registrations survive a restart. Without the `registry` module they stay in
    /// this process, and an application registers its workflows again when it starts.
    fn has_durable_registry(&self) -> bool {
        self.options().modules().contains(PostgresModule::Registry)
    }

    fn local_registry(&self) -> MutexGuard<'_, RegistryState> {
        self.local_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    async fn active_executions_by_version(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
    ) -> Result<BTreeMap<Version, u64>, CoreError> {
        let rows = sqlx::query_as::<_, (String, i64)>(
            "SELECT view_json #>> '{pins,definition,version}', COUNT(*)
             FROM flektor_executions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND workflow_id = $4
               AND status NOT IN
                   ('succeeded', 'compensated', 'failed', 'cancelled', 'short_circuited')
               AND view_json #>> '{pins,definition,version}' IS NOT NULL
             GROUP BY 1",
        )
        .bind_scope(scope)
        .bind(workflow_id)
        .fetch_all(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        rows.into_iter()
            .map(|(version, count)| {
                let version = version.parse().map_err(|_| CoreError::InvalidCommand {
                    reason: "stored workflow version is invalid".into(),
                })?;
                Ok((version, u64::try_from(count).unwrap_or_default()))
            })
            .collect()
    }

    fn version_status(row: &PgRow) -> Result<VersionStatus, CoreError> {
        let reason: Option<String> = row.try_get("disabled_reason").map_err(Self::core_sqlx)?;
        let Some(reason) = reason else {
            return Ok(VersionStatus::Active);
        };
        Ok(VersionStatus::Disabled {
            reason,
            actor: row.try_get("disabled_actor").map_err(Self::core_sqlx)?,
            changed_at: row.try_get("disabled_at").map_err(Self::core_sqlx)?,
        })
    }

    async fn ensure_workflow_registry_revision(
        connection: &mut PgConnection,
        scope: &ProductScope,
        definition_id: &str,
    ) -> Result<i64, CoreError> {
        sqlx::query(
            "INSERT INTO flektor_workflow_registry_revisions
             (organization_id, project_id, environment, definition_id)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (organization_id, project_id, environment, definition_id) DO NOTHING",
        )
        .bind_scope(scope)
        .bind(definition_id)
        .execute(&mut *connection)
        .await
        .map_err(Self::core_sqlx)?;
        sqlx::query_scalar(
            "SELECT revision FROM flektor_workflow_registry_revisions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 FOR UPDATE",
        )
        .bind_scope(scope)
        .bind(definition_id)
        .fetch_one(&mut *connection)
        .await
        .map_err(Self::core_sqlx)
    }

    async fn bump_workflow_registry_revision(
        connection: &mut PgConnection,
        scope: &ProductScope,
        definition_id: &str,
    ) -> Result<i64, CoreError> {
        sqlx::query_scalar(
            "UPDATE flektor_workflow_registry_revisions
             SET revision = revision + 1
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND revision < 9223372036854775807
             RETURNING revision",
        )
        .bind_scope(scope)
        .bind(definition_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(Self::core_sqlx)?
        .ok_or(CoreError::ExecutionConflict)
    }

    async fn lock_workflow_registry(
        connection: &mut PgConnection,
        scope: &ProductScope,
        definition_id: &str,
    ) -> Result<(), CoreError> {
        let key = format!("{}:{}", scope.canonical_key(), definition_id);
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(key)
            .execute(&mut *connection)
            .await
            .map_err(Self::core_sqlx)?;
        Ok(())
    }

    async fn registry_row_exists(
        connection: &mut PgConnection,
        statement: &'static str,
        scope: &ProductScope,
        workflow_id: &str,
        version: &str,
    ) -> Result<bool, CoreError> {
        sqlx::query_scalar::<_, bool>(statement)
            .bind_scope(scope)
            .bind(workflow_id)
            .bind(version)
            .fetch_one(connection)
            .await
            .map_err(Self::core_sqlx)
    }
}

#[async_trait]
impl ExecutionWorkflowRegistryStore for PostgresStorage {
    async fn count_organization_registrations(
        &self,
        organization_id: &str,
    ) -> Result<OrganizationRegistrationRemoval, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        let mut connection = self.pool.acquire().await.map_err(Self::core_sqlx)?;
        let installed = self.installed_modules_on(&mut connection).await?;
        let local_workflows = self
            .local_registry()
            .organization_registration_count(organization_id);
        Ok(OrganizationRegistrationRemoval {
            workflows: local_workflows
                + Self::count_registrations(
                    &mut connection,
                    installed,
                    PostgresModule::Registry,
                    "SELECT COUNT(*) FROM flektor_workflow_registry WHERE organization_id = $1",
                    organization_id,
                )
                .await?,
            entities: Self::count_registrations(
                &mut connection,
                installed,
                PostgresModule::Entities,
                "SELECT COUNT(*) FROM flektor_entities WHERE organization_id = $1",
                organization_id,
            )
            .await?,
            source_bindings: Self::count_registrations(
                &mut connection,
                installed,
                PostgresModule::Events,
                "SELECT COUNT(*) FROM flektor_source_bindings WHERE organization_id = $1",
                organization_id,
            )
            .await?,
        })
    }

    async fn remove_organization_registrations(
        &self,
        organization_id: &str,
    ) -> Result<OrganizationRegistrationRemoval, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let installed = PostgresMigrator::installed_on(&mut transaction).await?;
        let workflows = Self::remove_registrations(
            &mut transaction,
            installed,
            PostgresModule::Registry,
            "DELETE FROM flektor_workflow_registry WHERE organization_id = $1",
            organization_id,
        )
        .await?;
        Self::remove_registrations(
            &mut transaction,
            installed,
            PostgresModule::Registry,
            "DELETE FROM flektor_workflow_registry_revisions WHERE organization_id = $1",
            organization_id,
        )
        .await?;
        let entities = Self::remove_registrations(
            &mut transaction,
            installed,
            PostgresModule::Entities,
            "DELETE FROM flektor_entities WHERE organization_id = $1",
            organization_id,
        )
        .await?;
        let source_bindings = Self::remove_registrations(
            &mut transaction,
            installed,
            PostgresModule::Events,
            "DELETE FROM flektor_source_bindings WHERE organization_id = $1",
            organization_id,
        )
        .await?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        let local_workflows = self.local_registry().remove_organization(organization_id);
        Ok(OrganizationRegistrationRemoval {
            workflows: workflows + local_workflows,
            entities,
            source_bindings,
        })
    }

    async fn register_workflow(
        &self,
        record: WorkflowRegistryRecord,
    ) -> Result<RegistrationDecision, CoreError> {
        record.validate().map_err(|_| CoreError::InvalidCommand {
            reason: "workflow registration is invalid".into(),
        })?;
        if !self.has_durable_registry() {
            return self
                .local_registry()
                .register(record.registration)
                .map_err(WorkflowRegistryError::into_core_error);
        }
        let registration = record.registration;
        let scope = &registration.scope;
        let version = registration.version.to_string();
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        Self::lock_workflow_registry(&mut transaction, scope, &registration.definition_id).await?;
        Self::ensure_workflow_registry_revision(
            &mut transaction,
            scope,
            &registration.definition_id,
        )
        .await?;

        if let Some(tag) = &registration.version_tag {
            let tag_version = sqlx::query_scalar::<_, String>(
                "SELECT version FROM flektor_workflow_registry_tags
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4 AND tag = $5",
            )
            .bind_scope(scope)
            .bind(&registration.definition_id)
            .bind(tag)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
            if tag_version.is_some_and(|existing| existing.as_str() != version.as_str()) {
                return Err(CoreError::ExecutionConflict);
            }
        }

        let existing = sqlx::query_scalar::<_, Json<Value>>(
            "SELECT record_json FROM flektor_workflow_registry
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND version = $5 FOR UPDATE",
        )
        .bind_scope(scope)
        .bind(&registration.definition_id)
        .bind(&version)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if let Some(existing) = existing {
            let existing: WorkflowRegistryRecord = Self::decode(existing.0)?;
            let same_artifact = existing.registration.artifact.digest
                == registration.artifact.digest
                && existing.registration.program.owner_key() == registration.program.owner_key();
            if !same_artifact {
                return Err(CoreError::ExecutionConflict);
            }
            if let Some(tag) = &registration.version_tag {
                let inserted_tag = sqlx::query_scalar::<_, String>(
                    "INSERT INTO flektor_workflow_registry_tags
                     (organization_id, project_id, environment, definition_id, tag, version)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (organization_id, project_id, environment, definition_id, tag)
                     DO NOTHING
                     RETURNING tag",
                )
                .bind_scope(scope)
                .bind(&registration.definition_id)
                .bind(tag)
                .bind(&version)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(Self::core_sqlx)?;
                if inserted_tag.is_some() {
                    Self::bump_workflow_registry_revision(
                        &mut transaction,
                        scope,
                        &registration.definition_id,
                    )
                    .await?;
                }
            }
            transaction.commit().await.map_err(Self::core_sqlx)?;
            return Ok(RegistrationDecision {
                registration: existing.registration,
                outcome: ReceiptOutcome::Deduplicated,
            });
        }

        sqlx::query(
            "INSERT INTO flektor_workflow_registry
             (organization_id, project_id, environment, definition_id, version,
              version_major, version_minor, version_patch, record_json)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind_scope(scope)
        .bind(&registration.definition_id)
        .bind(&version)
        .bind(i64::try_from(registration.version.major).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(i64::try_from(registration.version.minor).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(i64::try_from(registration.version.patch).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(Json(Self::encode(&WorkflowRegistryRecord::new(
            registration.clone(),
        ))?))
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if let Some(tag) = &registration.version_tag {
            sqlx::query(
                "INSERT INTO flektor_workflow_registry_tags
                 (organization_id, project_id, environment, definition_id, tag, version)
                 VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind_scope(scope)
            .bind(&registration.definition_id)
            .bind(tag)
            .bind(&version)
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
        }
        Self::bump_workflow_registry_revision(&mut transaction, scope, &registration.definition_id)
            .await?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(RegistrationDecision {
            registration,
            outcome: ReceiptOutcome::Created,
        })
    }

    async fn lookup_workflow(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        if !self.has_durable_registry() {
            return self
                .local_registry()
                .lookup(scope, definition_id, selector)
                .map(|registration| registration.map(WorkflowRegistryRecord::new))
                .map_err(WorkflowRegistryError::into_core_error);
        }
        let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "SELECT record_json FROM flektor_workflow_registry
             WHERE organization_id = ",
        );
        push_scope(&mut query, scope);
        query.push(" AND definition_id = ").push_bind(definition_id);
        match selector {
            VersionSelector::Version(version) => {
                query.push(" AND version = ").push_bind(version.to_string());
            }
            VersionSelector::Latest => {}
            VersionSelector::Deployment => {
                query
                    .push(
                        " AND version = (SELECT tag.version FROM flektor_workflow_registry_tags tag
                 WHERE tag.organization_id = flektor_workflow_registry.organization_id
                   AND tag.project_id = flektor_workflow_registry.project_id
                   AND tag.environment = flektor_workflow_registry.environment
                   AND tag.definition_id = flektor_workflow_registry.definition_id
                   AND tag.tag = ",
                    )
                    .push_bind("deployment")
                    .push(")");
            }
            VersionSelector::Tag(tag) => {
                query
                    .push(
                        " AND version = (SELECT tag.version FROM flektor_workflow_registry_tags tag
                     WHERE tag.organization_id = flektor_workflow_registry.organization_id
                       AND tag.project_id = flektor_workflow_registry.project_id
                       AND tag.environment = flektor_workflow_registry.environment
                       AND tag.definition_id = flektor_workflow_registry.definition_id
                       AND tag.tag = ",
                    )
                    .push_bind(tag)
                    .push(")");
            }
        }
        query.push(" ORDER BY version_major DESC, version_minor DESC, version_patch DESC LIMIT 1");
        let record = query
            .build_query_scalar::<Json<Value>>()
            .fetch_optional(&self.pool)
            .await
            .map_err(Self::core_sqlx)?;
        record.map(|record| Self::decode(record.0)).transpose()
    }

    async fn lookup_workflow_for_start(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        let record = self.lookup_workflow(scope, definition_id, selector).await?;
        let Some(record) = record else {
            return Ok(None);
        };
        let version = record.registration.version.to_string();
        let disabled = if self.has_durable_registry() {
            sqlx::query_scalar::<_, bool>(WORKFLOW_VERSION_DISABLED)
                .bind_scope(scope)
                .bind(definition_id)
                .bind(&version)
                .fetch_one(&self.pool)
                .await
                .map_err(Self::core_sqlx)?
        } else {
            self.local_registry().is_version_disabled(
                scope,
                definition_id,
                record.registration.version,
            )
        };
        if disabled {
            return Err(CoreError::WorkflowVersionDisabled {
                workflow_id: definition_id.to_owned(),
                version,
            });
        }
        Ok(Some(record))
    }

    async fn update_workflow_tag(
        &self,
        scope: &ProductScope,
        mutation: WorkflowTagMutation,
    ) -> Result<TagUpdate, CoreError> {
        if !self.has_durable_registry() {
            return self
                .local_registry()
                .update_tag_with_context(scope, &mutation)
                .map_err(WorkflowRegistryError::into_core_error);
        }
        mutation
            .context
            .validate()
            .map_err(|_| CoreError::PolicyRejected {
                reason: "workflow registry mutation was rejected".into(),
            })?;
        validate_version_tag(&mutation.tag).map_err(|_| CoreError::PolicyRejected {
            reason: "workflow registry mutation was rejected".into(),
        })?;
        let expected_revision =
            i64::try_from(mutation.expected_revision).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow registry revision is invalid".into(),
            })?;
        let target = mutation.target_version.to_string();
        let expected = mutation.expected_version.map(|version| version.to_string());
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        Self::lock_workflow_registry(&mut transaction, scope, &mutation.workflow_id).await?;
        let actual_revision =
            Self::ensure_workflow_registry_revision(&mut transaction, scope, &mutation.workflow_id)
                .await?;
        if actual_revision != expected_revision {
            return Err(CoreError::AdminRevisionConflict {
                expected: mutation.expected_revision,
                actual: u64::try_from(actual_revision).unwrap_or_default(),
            });
        }
        let previous = sqlx::query_scalar::<_, String>(
            "SELECT version FROM flektor_workflow_registry_tags
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND tag = $5",
        )
        .bind_scope(scope)
        .bind(&mutation.workflow_id)
        .bind(&mutation.tag)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if previous != expected {
            return Err(CoreError::WorkflowRegistrationConflict);
        }
        let target_exists = Self::registry_row_exists(
            &mut transaction,
            WORKFLOW_VERSION_EXISTS,
            scope,
            &mutation.workflow_id,
            &target,
        )
        .await?;
        if !target_exists {
            return Err(CoreError::CommandNotFound {
                identifier: "workflow version".into(),
            });
        }
        let disabled = Self::registry_row_exists(
            &mut transaction,
            WORKFLOW_VERSION_DISABLED,
            scope,
            &mutation.workflow_id,
            &target,
        )
        .await?;
        if disabled {
            return Err(CoreError::WorkflowVersionDisabled {
                workflow_id: mutation.workflow_id,
                version: target,
            });
        }
        let actual = u64::try_from(actual_revision).unwrap_or_default();
        if previous.as_deref() == Some(target.as_str()) {
            transaction.commit().await.map_err(Self::core_sqlx)?;
            return Ok(TagUpdate {
                tag: mutation.tag,
                previous: mutation.expected_version,
                current: mutation.target_version,
                revision: actual,
            });
        }
        let revision =
            Self::bump_workflow_registry_revision(&mut transaction, scope, &mutation.workflow_id)
                .await?;
        sqlx::query(
            "INSERT INTO flektor_workflow_registry_tags
             (organization_id, project_id, environment, definition_id, tag, version)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (organization_id, project_id, environment, definition_id, tag)
             DO UPDATE SET version = EXCLUDED.version",
        )
        .bind_scope(scope)
        .bind(&mutation.workflow_id)
        .bind(&mutation.tag)
        .bind(&target)
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        sqlx::query(
            "INSERT INTO flektor_workflow_registry_tag_history
             (organization_id, project_id, environment, definition_id, tag, revision,
              previous_version, current_version, actor, reason, changed_at, command_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        )
        .bind_scope(scope)
        .bind(&mutation.workflow_id)
        .bind(&mutation.tag)
        .bind(revision)
        .bind(previous.as_deref())
        .bind(&target)
        .bind(&mutation.context.actor)
        .bind(&mutation.context.reason)
        .bind(mutation.context.at)
        .bind(&mutation.context.command_id)
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        sqlx::query(
            "DELETE FROM flektor_workflow_registry_tag_history
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND tag = $5 AND revision NOT IN (
                   SELECT revision FROM flektor_workflow_registry_tag_history
                   WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                     AND definition_id = $4 AND tag = $5
                   ORDER BY revision DESC LIMIT $6
               )",
        )
        .bind_scope(scope)
        .bind(&mutation.workflow_id)
        .bind(&mutation.tag)
        .bind(i64::try_from(MAX_WORKFLOW_TAG_HISTORY).unwrap_or(i64::MAX))
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        let previous = previous
            .map(|version| {
                version.parse().map_err(|_| CoreError::InvalidCommand {
                    reason: "stored workflow version is invalid".into(),
                })
            })
            .transpose()?;
        Ok(TagUpdate {
            tag: mutation.tag,
            previous,
            current: mutation.target_version,
            revision: u64::try_from(revision).unwrap_or_default(),
        })
    }

    async fn set_workflow_version_disabled(
        &self,
        scope: &ProductScope,
        mutation: WorkflowVersionMutation,
    ) -> Result<VersionDisableUpdate, CoreError> {
        if !self.has_durable_registry() {
            return self
                .local_registry()
                .set_version_disabled(
                    scope,
                    &mutation.workflow_id,
                    mutation.version,
                    mutation.disabled,
                    mutation.expected_revision,
                    mutation.context,
                )
                .map_err(WorkflowRegistryError::into_core_error);
        }
        mutation
            .context
            .validate()
            .map_err(|_| CoreError::PolicyRejected {
                reason: "workflow registry mutation was rejected".into(),
            })?;
        let expected_revision =
            i64::try_from(mutation.expected_revision).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow registry revision is invalid".into(),
            })?;
        let version = mutation.version.to_string();
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        Self::lock_workflow_registry(&mut transaction, scope, &mutation.workflow_id).await?;
        let actual_revision =
            Self::ensure_workflow_registry_revision(&mut transaction, scope, &mutation.workflow_id)
                .await?;
        if actual_revision != expected_revision {
            return Err(CoreError::AdminRevisionConflict {
                expected: mutation.expected_revision,
                actual: u64::try_from(actual_revision).unwrap_or_default(),
            });
        }
        let status = sqlx::query(
            "SELECT disabled_reason, disabled_actor, disabled_at
             FROM flektor_workflow_registry
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND version = $5",
        )
        .bind_scope(scope)
        .bind(&mutation.workflow_id)
        .bind(&version)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?
        .ok_or_else(|| CoreError::CommandNotFound {
            identifier: "workflow version".into(),
        })?;
        let existing_status = Self::version_status(&status)?;
        if existing_status.is_disabled() == mutation.disabled {
            transaction.commit().await.map_err(Self::core_sqlx)?;
            return Ok(VersionDisableUpdate {
                version: mutation.version,
                status: existing_status,
                revision: u64::try_from(actual_revision).unwrap_or_default(),
            });
        }
        if mutation.disabled {
            let selected = sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (
                     SELECT 1 FROM flektor_workflow_registry_tags
                     WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                       AND definition_id = $4 AND version = $5
                 )",
            )
            .bind_scope(scope)
            .bind(&mutation.workflow_id)
            .bind(&version)
            .fetch_one(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
            if selected {
                return Err(CoreError::WorkflowVersionTagInUse);
            }
        }
        let revision =
            Self::bump_workflow_registry_revision(&mut transaction, scope, &mutation.workflow_id)
                .await?;
        let next_status = if mutation.disabled {
            VersionStatus::Disabled {
                reason: mutation.context.reason,
                actor: mutation.context.actor,
                changed_at: mutation.context.at,
            }
        } else {
            VersionStatus::Active
        };
        let (reason, actor, changed_at) = match &next_status {
            VersionStatus::Disabled {
                reason,
                actor,
                changed_at,
            } => (Some(reason), Some(actor), Some(changed_at)),
            VersionStatus::Active => (None, None, None),
        };
        sqlx::query(
            "UPDATE flektor_workflow_registry
             SET disabled_reason = $6, disabled_actor = $7, disabled_at = $8
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND version = $5",
        )
        .bind_scope(scope)
        .bind(&mutation.workflow_id)
        .bind(&version)
        .bind(reason)
        .bind(actor)
        .bind(changed_at)
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(VersionDisableUpdate {
            version: mutation.version,
            status: next_status,
            revision: u64::try_from(revision).unwrap_or_default(),
        })
    }

    async fn workflow_tag_history(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        tag: &str,
    ) -> Result<Vec<TagHistoryEntry>, CoreError> {
        validate_version_tag(tag).map_err(|_| CoreError::PolicyRejected {
            reason: "workflow registry mutation was rejected".into(),
        })?;
        if !self.has_durable_registry() {
            return Ok(self
                .local_registry()
                .tag_history(scope, workflow_id, tag)
                .to_vec());
        }
        let rows = sqlx::query(
            "SELECT organization_id, project_id, environment, definition_id, tag, revision,
                    previous_version, current_version, actor, reason, changed_at, command_id
             FROM (
                 SELECT * FROM flektor_workflow_registry_tag_history
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4 AND tag = $5
                 ORDER BY revision DESC LIMIT $6
             ) history
             ORDER BY revision ASC",
        )
        .bind_scope(scope)
        .bind(workflow_id)
        .bind(tag)
        .bind(i64::try_from(MAX_WORKFLOW_TAG_HISTORY).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        rows.into_iter()
            .map(|row| {
                let previous = row
                    .try_get::<Option<String>, _>("previous_version")
                    .map_err(Self::core_sqlx)?
                    .map(|version| {
                        version.parse().map_err(|_| CoreError::InvalidCommand {
                            reason: "stored workflow version is invalid".into(),
                        })
                    })
                    .transpose()?;
                let current = row
                    .try_get::<String, _>("current_version")
                    .map_err(Self::core_sqlx)?
                    .parse()
                    .map_err(|_| CoreError::InvalidCommand {
                        reason: "stored workflow version is invalid".into(),
                    })?;
                let revision: i64 = row.try_get("revision").map_err(Self::core_sqlx)?;
                Ok(TagHistoryEntry {
                    scope: ProductScope::new(
                        row.try_get::<String, _>("organization_id")
                            .map_err(Self::core_sqlx)?,
                        row.try_get::<String, _>("project_id")
                            .map_err(Self::core_sqlx)?,
                        row.try_get::<String, _>("environment")
                            .map_err(Self::core_sqlx)?,
                    )
                    .map_err(|_| CoreError::InvalidCommand {
                        reason: "stored workflow scope is invalid".into(),
                    })?,
                    workflow_id: row.try_get("definition_id").map_err(Self::core_sqlx)?,
                    tag: row.try_get("tag").map_err(Self::core_sqlx)?,
                    previous,
                    current,
                    actor: row.try_get("actor").map_err(Self::core_sqlx)?,
                    reason: row.try_get("reason").map_err(Self::core_sqlx)?,
                    at: row.try_get("changed_at").map_err(Self::core_sqlx)?,
                    command_id: row.try_get("command_id").map_err(Self::core_sqlx)?,
                    revision: u64::try_from(revision).unwrap_or_default(),
                })
            })
            .collect()
    }

    async fn list_workflow_versions(
        &self,
        scope: &ProductScope,
        query: WorkflowVersionsQuery,
    ) -> Result<WorkflowVersionPage, CoreError> {
        if !self.has_durable_registry() {
            let active = self
                .active_executions_by_version(scope, &query.workflow_id)
                .await?;
            return self
                .local_registry()
                .version_page(
                    scope,
                    &query.workflow_id,
                    query.after,
                    query.limit,
                    &active,
                    false,
                )
                .map_err(WorkflowRegistryError::into_core_error);
        }
        let exists = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_workflow_registry
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4
             )",
        )
        .bind_scope(scope)
        .bind(&query.workflow_id)
        .fetch_one(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        if !exists {
            return Err(CoreError::CommandNotFound {
                identifier: "workflow version".into(),
            });
        }
        let limit = query.limit.clamp(1, MAX_WORKFLOW_VERSION_PAGE_SIZE);
        let fetch_limit = i64::try_from(limit + 1).unwrap_or(i64::MAX);
        let mut statement = QueryBuilder::<Postgres>::new(
            "SELECT registry.version, registry.disabled_reason, registry.disabled_actor,
                    registry.disabled_at,
                    COALESCE(array_agg(tags.tag ORDER BY tags.tag)
                        FILTER (WHERE tags.tag IS NOT NULL), ARRAY[]::text[]) AS tags,
                    (SELECT COUNT(*) FROM flektor_executions executions
                     WHERE executions.organization_id = registry.organization_id
                       AND executions.project_id = registry.project_id
                       AND executions.environment = registry.environment
                       AND executions.workflow_id = registry.definition_id
                       AND executions.status NOT IN
                           ('succeeded', 'compensated', 'failed', 'cancelled', 'short_circuited')
                       AND executions.view_json #>> '{pins,definition,version}' = registry.version)
                        AS active_executions
             FROM flektor_workflow_registry registry
             LEFT JOIN flektor_workflow_registry_tags tags
               ON tags.organization_id = registry.organization_id
              AND tags.project_id = registry.project_id
              AND tags.environment = registry.environment
              AND tags.definition_id = registry.definition_id
              AND tags.version = registry.version
             WHERE registry.organization_id = ",
        );
        statement
            .push_bind(&scope.organization_id)
            .push(" AND registry.project_id = ")
            .push_bind(&scope.project_id)
            .push(" AND registry.environment = ")
            .push_bind(&scope.environment)
            .push(" AND registry.definition_id = ")
            .push_bind(&query.workflow_id);
        if let Some(after) = query.after {
            let major = i64::try_from(after.major).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow version is invalid".into(),
            })?;
            let minor = i64::try_from(after.minor).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow version is invalid".into(),
            })?;
            let patch = i64::try_from(after.patch).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow version is invalid".into(),
            })?;
            statement
                .push(" AND (registry.version_major, registry.version_minor, registry.version_patch) > (")
                .push_bind(major)
                .push(", ")
                .push_bind(minor)
                .push(", ")
                .push_bind(patch)
                .push(")");
        }
        statement
            .push(" GROUP BY registry.organization_id, registry.project_id, registry.environment,")
            .push(" registry.definition_id, registry.version, registry.version_major,")
            .push(" registry.version_minor, registry.version_patch, registry.disabled_reason,")
            .push(" registry.disabled_actor, registry.disabled_at")
            .push(" ORDER BY registry.version_major, registry.version_minor,")
            .push(" registry.version_patch LIMIT ")
            .push_bind(fetch_limit);
        let rows = statement
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(Self::core_sqlx)?;
        let has_more = rows.len() > limit;
        let mut items = Vec::with_capacity(rows.len().min(limit));
        for row in rows.into_iter().take(limit) {
            let version = row
                .try_get::<String, _>("version")
                .map_err(Self::core_sqlx)?
                .parse()
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "stored workflow version is invalid".into(),
                })?;
            let status = Self::version_status(&row)?;
            let tags: Vec<String> = row.try_get("tags").map_err(Self::core_sqlx)?;
            let active_executions: i64 =
                row.try_get("active_executions").map_err(Self::core_sqlx)?;
            items.push(WorkflowVersionSummary {
                version,
                status,
                tags,
                active_executions: u64::try_from(active_executions).unwrap_or_default(),
            });
        }
        let next_after = has_more
            .then(|| items.last().map(|item| item.version))
            .flatten();
        let revision: i64 = sqlx::query_scalar(
            "SELECT revision FROM flektor_workflow_registry_revisions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4",
        )
        .bind_scope(scope)
        .bind(&query.workflow_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?
        .unwrap_or_default();
        Ok(WorkflowVersionPage {
            items,
            next_after,
            active_counts_approximate: false,
            revision: u64::try_from(revision).unwrap_or_default(),
        })
    }

    async fn register_source_binding(
        &self,
        record: SourceBindingRecord,
    ) -> Result<SourceBindingRecord, CoreError> {
        self.register_source_binding_pg(record).await
    }

    async fn set_source_binding_status(
        &self,
        binding: &SourceBindingRef,
        status: SourceBindingStatus,
    ) -> Result<SourceBindingRecord, CoreError> {
        self.set_source_binding_status_pg(binding, status).await
    }

    async fn lookup_source_binding(
        &self,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBindingRecord>, CoreError> {
        self.lookup_source_binding_pg(binding).await
    }

    async fn list_source_bindings(
        &self,
        context: &NodeContext,
    ) -> Result<Vec<SourceBindingRecord>, CoreError> {
        self.list_source_bindings_pg(context).await
    }
}
