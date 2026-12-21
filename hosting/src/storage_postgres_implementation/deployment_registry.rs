//! PostgreSQL authority for worker builds and rollout policies.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{NodeContext, ProductScope, WorkerDescriptor};
use flektor_contracts::domain::deployment::{
    BuildState, DeploymentBuild, DeploymentId, DeploymentRegistryLimits, RolloutDecision,
    RolloutPolicy, RolloutPolicyRecord, SetBuildStateRequest, SetRolloutPolicyRequest,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::RequestFingerprint;
use flektor_contracts::ports::{
    DeploymentBuildCursor, DeploymentBuildPage, DeploymentBuildPageRequest,
    DeploymentMutationIdentity, DeploymentRegistryPort,
};
use serde_json::Value;
use sqlx::postgres::PgRow as PostgresPgRow;
use sqlx::{PgConnection, Row, Transaction, types::Json};
use std::fmt::Display as FmtDisplay;

use crate::storage_postgres_implementation::PostgresStorage;

const MAX_DEPLOYMENT_BUILD_QUERY: usize = 10_000;

#[derive(Clone)]
pub struct PostgresDeploymentRegistry {
    storage: PostgresStorage,
    limits: DeploymentRegistryLimits,
}

impl PostgresDeploymentRegistry {
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self {
            storage,
            limits: DeploymentRegistryLimits::default(),
        }
    }

    pub fn with_limits(
        storage: PostgresStorage,
        limits: DeploymentRegistryLimits,
    ) -> Result<Self, CoreError> {
        limits.validate()?;
        Ok(Self { storage, limits })
    }

    fn unavailable(_error: impl FmtDisplay) -> CoreError {
        CoreError::DeploymentRegistryUnavailable
    }

    fn counter(value: u64) -> Result<i64, CoreError> {
        i64::try_from(value).map_err(|_| CoreError::DeploymentRegistryUnavailable)
    }

    fn state_name(state: BuildState) -> &'static str {
        match state {
            BuildState::Registered => "registered",
            BuildState::Ready => "ready",
            BuildState::Draining => "draining",
            BuildState::Retired => "retired",
        }
    }

    fn state_from_row(value: &str) -> Result<BuildState, CoreError> {
        match value {
            "registered" => Ok(BuildState::Registered),
            "ready" => Ok(BuildState::Ready),
            "draining" => Ok(BuildState::Draining),
            "retired" => Ok(BuildState::Retired),
            _ => Err(CoreError::DeploymentRegistryUnavailable),
        }
    }

    async fn verify_membership(
        connection: &mut PgConnection,
        identity: &DeploymentMutationIdentity,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        identity.validate()?;
        let current = sqlx::query(
            "SELECT 1 FROM flektor_engine_membership
             WHERE instance_id = $1 AND epoch = $2 AND state = 'active' AND expires_at > $3
             FOR SHARE",
        )
        .bind(&identity.engine_instance_id)
        .bind(Self::counter(identity.engine_epoch)?)
        .bind(now)
        .fetch_optional(connection)
        .await
        .map_err(Self::unavailable)?
        .is_some();
        if current {
            Ok(())
        } else {
            Err(CoreError::InvalidFencing)
        }
    }

    fn build_row(row: &PostgresPgRow) -> Result<(DeploymentBuild, String, u32), CoreError> {
        let value = row
            .try_get::<Json<Value>, _>("build_json")
            .map_err(Self::unavailable)?
            .0;
        let mut build: DeploymentBuild =
            serde_json::from_value(value).map_err(Self::unavailable)?;
        let state = row
            .try_get::<String, _>("state")
            .map_err(Self::unavailable)?;
        build.state = Self::state_from_row(&state)?;
        build.revision = row
            .try_get::<i64, _>("revision")
            .map_err(Self::unavailable)?
            .try_into()
            .map_err(|_| CoreError::DeploymentRegistryUnavailable)?;
        let connected = row
            .try_get::<i64, _>("connected_workers")
            .map_err(Self::unavailable)?
            .try_into()
            .map_err(|_| CoreError::DeploymentRegistryUnavailable)?;
        build.connected_workers = connected;
        Ok((build, state, connected))
    }

    async fn load_build(
        connection: &mut PgConnection,
        scope: &ProductScope,
        build_id: &str,
        lock: bool,
    ) -> Result<Option<DeploymentBuild>, CoreError> {
        let query = if lock {
            "SELECT b.build_json, b.state, b.revision,
                    (SELECT COUNT(*)::BIGINT FROM flektor_deployment_workers dw
                     JOIN flektor_worker_placements wp USING (worker_id)
                     WHERE dw.organization_id = b.organization_id
                       AND dw.project_id = b.project_id
                       AND dw.environment = b.environment
                       AND dw.build_id = b.build_id AND wp.state = 'active') AS connected_workers
             FROM flektor_deployment_builds b
             WHERE b.organization_id = $1 AND b.project_id = $2
               AND b.environment = $3 AND b.build_id = $4 FOR UPDATE OF b"
        } else {
            "SELECT b.build_json, b.state, b.revision,
                    (SELECT COUNT(*)::BIGINT FROM flektor_deployment_workers dw
                     JOIN flektor_worker_placements wp USING (worker_id)
                     WHERE dw.organization_id = b.organization_id
                       AND dw.project_id = b.project_id
                       AND dw.environment = b.environment
                       AND dw.build_id = b.build_id AND wp.state = 'active') AS connected_workers
             FROM flektor_deployment_builds b
             WHERE b.organization_id = $1 AND b.project_id = $2
               AND b.environment = $3 AND b.build_id = $4"
        };
        let row = sqlx::query(query)
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(build_id)
            .fetch_optional(connection)
            .await
            .map_err(Self::unavailable)?;
        row.map(|row| Self::build_row(&row).map(|(build, _, _)| build))
            .transpose()
    }

    async fn list_build_rows(
        connection: &mut PgConnection,
        scope: &ProductScope,
        deployment_name: Option<&str>,
        limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        let limit = limit.clamp(1, MAX_DEPLOYMENT_BUILD_QUERY);
        let rows = sqlx::query(
            "SELECT b.build_json, b.state, b.revision,
                    COUNT(wp.worker_id)::BIGINT AS connected_workers
             FROM flektor_deployment_builds b
             LEFT JOIN flektor_deployment_workers dw
               ON dw.organization_id = b.organization_id
              AND dw.project_id = b.project_id AND dw.environment = b.environment
              AND dw.deployment_name = b.deployment_name AND dw.build_id = b.build_id
             LEFT JOIN flektor_worker_placements wp
               ON wp.worker_id = dw.worker_id AND wp.state = 'active'
             WHERE b.organization_id = $1 AND b.project_id = $2 AND b.environment = $3
               AND ($4::TEXT IS NULL OR b.deployment_name = $4)
             GROUP BY b.build_json, b.state, b.revision, b.deployment_name, b.build_id
             ORDER BY b.deployment_name, b.build_id LIMIT $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(deployment_name)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(connection)
        .await
        .map_err(Self::unavailable)?;
        rows.into_iter()
            .map(|row| Self::build_row(&row).map(|(build, _, _)| build))
            .collect()
    }

    async fn list_build_page_rows(
        connection: &mut PgConnection,
        scope: &ProductScope,
        cursor: Option<&DeploymentBuildCursor>,
        page_size: usize,
    ) -> Result<DeploymentBuildPage, CoreError> {
        let page_size = page_size.clamp(1, 100);
        let rows = sqlx::query(
            "SELECT b.build_json, b.state, b.revision,
                    COUNT(wp.worker_id)::BIGINT AS connected_workers
             FROM flektor_deployment_builds b
             LEFT JOIN flektor_deployment_workers dw
               ON dw.organization_id = b.organization_id
              AND dw.project_id = b.project_id AND dw.environment = b.environment
              AND dw.deployment_name = b.deployment_name AND dw.build_id = b.build_id
             LEFT JOIN flektor_worker_placements wp
               ON wp.worker_id = dw.worker_id AND wp.state = 'active'
             WHERE b.organization_id = $1 AND b.project_id = $2 AND b.environment = $3
               AND ($4::TEXT IS NULL OR b.deployment_name > $4
                    OR (b.deployment_name = $4 AND b.build_id > $5))
             GROUP BY b.build_json, b.state, b.revision, b.deployment_name, b.build_id
             ORDER BY b.deployment_name, b.build_id LIMIT $6",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(cursor.map(DeploymentBuildCursor::deployment_name))
        .bind(cursor.map(DeploymentBuildCursor::build_id))
        .bind(i64::try_from(page_size + 1).unwrap_or(i64::MAX))
        .fetch_all(connection)
        .await
        .map_err(Self::unavailable)?;
        let mut builds = rows
            .into_iter()
            .map(|row| Self::build_row(&row).map(|(build, _, _)| build))
            .collect::<Result<Vec<_>, _>>()?;
        let has_more = builds.len() > page_size;
        if has_more {
            builds.truncate(page_size);
        }
        let next_page_token = if has_more {
            builds
                .last()
                .map(|build| DeploymentBuildCursor::after(scope, build).encode())
                .transpose()?
        } else {
            None
        };
        Ok(DeploymentBuildPage {
            builds,
            next_page_token,
        })
    }

    async fn ensure_deployment(
        connection: &mut PgConnection,
        deployment: &DeploymentId,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "INSERT INTO flektor_deployments (
                organization_id, project_id, environment, deployment_name,
                revision, created_at, updated_at
             ) VALUES ($1, $2, $3, $4, 1, $5, $5)
             ON CONFLICT (organization_id, project_id, environment, deployment_name)
             DO NOTHING",
        )
        .bind(&deployment.scope.organization_id)
        .bind(&deployment.scope.project_id)
        .bind(&deployment.scope.environment)
        .bind(&deployment.name)
        .bind(now)
        .execute(&mut *connection)
        .await
        .map_err(Self::unavailable)?;
        sqlx::query(
            "SELECT 1 FROM flektor_deployments
             WHERE organization_id = $1 AND project_id = $2
               AND environment = $3 AND deployment_name = $4 FOR UPDATE",
        )
        .bind(&deployment.scope.organization_id)
        .bind(&deployment.scope.project_id)
        .bind(&deployment.scope.environment)
        .bind(&deployment.name)
        .fetch_one(connection)
        .await
        .map_err(Self::unavailable)?;
        Ok(())
    }

    async fn upsert_build_row(
        connection: &mut PgConnection,
        build: &DeploymentBuild,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let build_json = serde_json::to_value(build).map_err(Self::unavailable)?;
        sqlx::query(
            "INSERT INTO flektor_deployment_builds (
                organization_id, project_id, environment, deployment_name, build_id,
                contract_digest, state, revision, build_json, created_at, updated_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10)
             ON CONFLICT (organization_id, project_id, environment, deployment_name, build_id)
             DO UPDATE SET contract_digest = EXCLUDED.contract_digest,
                           state = EXCLUDED.state, revision = EXCLUDED.revision,
                           build_json = EXCLUDED.build_json, updated_at = EXCLUDED.updated_at",
        )
        .bind(&build.deployment.scope.organization_id)
        .bind(&build.deployment.scope.project_id)
        .bind(&build.deployment.scope.environment)
        .bind(&build.deployment.name)
        .bind(&build.build_id)
        .bind(&build.contract_digest)
        .bind(Self::state_name(build.state))
        .bind(Self::counter(build.revision)?)
        .bind(Json(build_json))
        .bind(now)
        .execute(&mut *connection)
        .await
        .map_err(Self::unavailable)?;
        Ok(())
    }

    async fn bump_deployment_revision(
        connection: &mut PgConnection,
        build: &DeploymentBuild,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "UPDATE flektor_deployments SET revision = revision + 1, updated_at = $1
             WHERE organization_id = $2 AND project_id = $3
               AND environment = $4 AND deployment_name = $5",
        )
        .bind(now)
        .bind(&build.deployment.scope.organization_id)
        .bind(&build.deployment.scope.project_id)
        .bind(&build.deployment.scope.environment)
        .bind(&build.deployment.name)
        .execute(connection)
        .await
        .map_err(Self::unavailable)?;
        Ok(())
    }

    async fn upsert_build(
        connection: &mut PgConnection,
        build: &DeploymentBuild,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        Self::upsert_build_row(connection, build, now).await?;
        Self::bump_deployment_revision(connection, build, now).await
    }

    async fn policy_on(
        connection: &mut PgConnection,
        scope: &ProductScope,
        workflow_id: &str,
        lock: bool,
    ) -> Result<Option<RolloutPolicyRecord>, CoreError> {
        let query = if lock {
            "SELECT revision, policy_json, updated_at FROM flektor_rollout_policies
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND workflow_id = $4 FOR UPDATE"
        } else {
            "SELECT revision, policy_json, updated_at FROM flektor_rollout_policies
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND workflow_id = $4"
        };
        let row = sqlx::query(query)
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(workflow_id)
            .fetch_optional(connection)
            .await
            .map_err(Self::unavailable)?;
        row.map(|row| {
            let revision = row
                .try_get::<i64, _>("revision")
                .map_err(Self::unavailable)?
                .try_into()
                .map_err(|_| CoreError::DeploymentRegistryUnavailable)?;
            let policy_value = row
                .try_get::<Json<Value>, _>("policy_json")
                .map_err(Self::unavailable)?
                .0;
            let policy: RolloutPolicy =
                serde_json::from_value(policy_value).map_err(Self::unavailable)?;
            let record = RolloutPolicyRecord {
                scope: scope.clone(),
                workflow_id: workflow_id.to_owned(),
                revision,
                policy,
                updated_at: row.try_get("updated_at").map_err(Self::unavailable)?,
            };
            record.validate()?;
            Ok(record)
        })
        .transpose()
    }

    async fn verify_policy_builds(
        connection: &mut PgConnection,
        scope: &ProductScope,
        workflow_id: &str,
        policy: &RolloutPolicy,
    ) -> Result<(), CoreError> {
        policy
            .validate()
            .map_err(|_| CoreError::RolloutPolicyInvalid)?;
        let build_ids = match policy {
            RolloutPolicy::Pinned { build_id } => vec![build_id.as_str()],
            RolloutPolicy::Percent { builds } => {
                builds.iter().map(|build| build.build_id.as_str()).collect()
            }
        };
        for build_id in build_ids {
            let Some(build) = Self::load_build(connection, scope, build_id, true).await? else {
                return Err(CoreError::BuildNotRegistered);
            };
            if !build.state.accepts_new_starts()
                || !build
                    .workflows
                    .iter()
                    .any(|workflow| workflow.workflow_id == workflow_id)
            {
                return Err(CoreError::RolloutPolicyInvalid);
            }
        }
        Ok(())
    }

    fn request_fingerprint(
        request: &SetRolloutPolicyRequest,
    ) -> Result<RequestFingerprint, CoreError> {
        let input = serde_json::to_value(request).map_err(|_| CoreError::RolloutPolicyInvalid)?;
        Ok(RequestFingerprint::of(
            "deployment_rollout_policy",
            &request.scope.canonical_key(),
            &input,
        ))
    }

    fn build_state_request_fingerprint(
        request: &SetBuildStateRequest,
    ) -> Result<RequestFingerprint, CoreError> {
        let input = serde_json::to_value(request).map_err(|_| CoreError::BuildStateInvalid)?;
        Ok(RequestFingerprint::of(
            "deployment_build_state",
            &request.deployment.scope.canonical_key(),
            &input,
        ))
    }

    async fn lock_policy(
        transaction: &mut Transaction<'_, sqlx::Postgres>,
        scope: &ProductScope,
        workflow_id: &str,
    ) -> Result<(), CoreError> {
        let identity = format!("{}:{workflow_id}", scope.canonical_key());
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(identity)
            .execute(&mut **transaction)
            .await
            .map_err(Self::unavailable)?;
        Ok(())
    }

    async fn lock_build_state_command(
        transaction: &mut Transaction<'_, sqlx::Postgres>,
        scope: &ProductScope,
        command_id: &str,
    ) -> Result<(), CoreError> {
        let identity = format!("{}:build-state:{command_id}", scope.canonical_key());
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(identity)
            .execute(&mut **transaction)
            .await
            .map_err(Self::unavailable)?;
        Ok(())
    }

    async fn read_rollout_receipt(
        connection: &mut PgConnection,
        scope: &ProductScope,
        command_id: &str,
    ) -> Result<Option<(String, RolloutPolicyRecord)>, CoreError> {
        let row = sqlx::query(
            "SELECT fingerprint, receipt_json FROM flektor_rollout_command_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command_id)
        .fetch_optional(connection)
        .await
        .map_err(Self::unavailable)?;
        row.map(|row| {
            let fingerprint = row.try_get("fingerprint").map_err(Self::unavailable)?;
            let value = row
                .try_get::<Json<Value>, _>("receipt_json")
                .map_err(Self::unavailable)?
                .0;
            let receipt = serde_json::from_value(value).map_err(Self::unavailable)?;
            Ok((fingerprint, receipt))
        })
        .transpose()
    }

    async fn read_build_state_receipt(
        connection: &mut PgConnection,
        scope: &ProductScope,
        command_id: &str,
    ) -> Result<Option<(String, DeploymentBuild)>, CoreError> {
        let row = sqlx::query(
            "SELECT fingerprint, receipt_json FROM flektor_build_state_command_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command_id)
        .fetch_optional(connection)
        .await
        .map_err(Self::unavailable)?;
        row.map(|row| {
            let fingerprint = row.try_get("fingerprint").map_err(Self::unavailable)?;
            let value = row
                .try_get::<Json<Value>, _>("receipt_json")
                .map_err(Self::unavailable)?
                .0;
            let receipt = serde_json::from_value(value).map_err(Self::unavailable)?;
            Ok((fingerprint, receipt))
        })
        .transpose()
    }
}

#[async_trait]
impl DeploymentRegistryPort for PostgresDeploymentRegistry {
    async fn register_worker_build(
        &self,
        context: &NodeContext,
        mut build: DeploymentBuild,
        worker_id: &str,
        session_id: &str,
        identity: &DeploymentMutationIdentity,
    ) -> Result<DeploymentBuild, CoreError> {
        build.validate()?;
        identity.validate()?;
        if worker_id.trim().is_empty() || session_id.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "worker registration is invalid".into(),
            });
        }
        let now = context.authority_now();
        let mut transaction = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        Self::verify_membership(&mut transaction, identity, now).await?;
        let placement = sqlx::query(
            "SELECT descriptor_json FROM flektor_worker_placements
             WHERE worker_id = $1 AND engine_instance_id = $2 AND engine_epoch = $3
             FOR SHARE",
        )
        .bind(worker_id)
        .bind(&identity.engine_instance_id)
        .bind(Self::counter(identity.engine_epoch)?)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::unavailable)?
        .ok_or(CoreError::InvalidFencing)?;
        let descriptor_value = placement
            .try_get::<Json<Value>, _>("descriptor_json")
            .map_err(Self::unavailable)?
            .0;
        let descriptor: WorkerDescriptor =
            serde_json::from_value(descriptor_value).map_err(Self::unavailable)?;
        if descriptor.build_id != build.build_id
            || descriptor.capabilities != build.capabilities
            || descriptor.protocol_range != build.protocol_range
        {
            return Err(CoreError::DeploymentBuildConflict);
        }
        let count = sqlx::query(
            "SELECT COUNT(*)::BIGINT AS worker_count FROM flektor_worker_placements
             WHERE engine_instance_id = $1 AND engine_epoch = $2 AND state <> 'stale'",
        )
        .bind(&identity.engine_instance_id)
        .bind(Self::counter(identity.engine_epoch)?)
        .fetch_one(&mut *transaction)
        .await
        .map_err(Self::unavailable)?
        .try_get::<i64, _>("worker_count")
        .map_err(Self::unavailable)?;
        if usize::try_from(count).unwrap_or(usize::MAX)
            > self.limits.max_observable_workers_per_host
        {
            return Err(CoreError::DeploymentLimitExceeded);
        }
        Self::ensure_deployment(&mut transaction, &build.deployment, now).await?;
        let existing = Self::load_build(
            &mut transaction,
            &build.deployment.scope,
            &build.build_id,
            true,
        )
        .await?;
        let is_new_build = existing.is_none();
        if let Some(current) = existing {
            if current.deployment != build.deployment {
                return Err(CoreError::DeploymentBuildConflict);
            }
            if !current.immutable_matches(&build) {
                return Err(CoreError::DeploymentBuildConflict);
            }
            if current.state == BuildState::Retired {
                return Err(CoreError::BuildNotRegistered);
            }
            build.state = current.state;
            build.revision = current.revision;
            build.created_at = current.created_at;
        } else {
            let active = sqlx::query(
                "SELECT COUNT(*)::BIGINT AS active_count FROM flektor_deployment_builds
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND deployment_name = $4
                   AND state IN ('registered', 'ready', 'draining')",
            )
            .bind(&build.deployment.scope.organization_id)
            .bind(&build.deployment.scope.project_id)
            .bind(&build.deployment.scope.environment)
            .bind(&build.deployment.name)
            .fetch_one(&mut *transaction)
            .await
            .map_err(Self::unavailable)?
            .try_get::<i64, _>("active_count")
            .map_err(Self::unavailable)?;
            if usize::try_from(active).unwrap_or(usize::MAX)
                >= self.limits.max_active_builds_per_deployment
            {
                return Err(CoreError::DeploymentLimitExceeded);
            }
        }
        if is_new_build {
            // The worker row references its build, so create the immutable build identity first.
            // The deployment revision is bumped once below, after the worker-derived state is known.
            Self::upsert_build_row(&mut transaction, &build, now).await?;
        }
        sqlx::query(
            "INSERT INTO flektor_deployment_workers (
                worker_id, organization_id, project_id, environment, deployment_name,
                build_id, session_id, engine_instance_id, engine_epoch, updated_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             ON CONFLICT (worker_id) DO UPDATE SET
                organization_id = EXCLUDED.organization_id,
                project_id = EXCLUDED.project_id, environment = EXCLUDED.environment,
                deployment_name = EXCLUDED.deployment_name, build_id = EXCLUDED.build_id,
                session_id = EXCLUDED.session_id,
                engine_instance_id = EXCLUDED.engine_instance_id,
                engine_epoch = EXCLUDED.engine_epoch, updated_at = EXCLUDED.updated_at",
        )
        .bind(worker_id)
        .bind(&build.deployment.scope.organization_id)
        .bind(&build.deployment.scope.project_id)
        .bind(&build.deployment.scope.environment)
        .bind(&build.deployment.name)
        .bind(&build.build_id)
        .bind(session_id)
        .bind(&identity.engine_instance_id)
        .bind(Self::counter(identity.engine_epoch)?)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(Self::unavailable)?;
        let connected = sqlx::query(
            "SELECT COUNT(*)::BIGINT AS connected_workers
             FROM flektor_deployment_workers dw
             JOIN flektor_worker_placements wp USING (worker_id)
             WHERE dw.organization_id = $1 AND dw.project_id = $2
               AND dw.environment = $3 AND dw.deployment_name = $4
               AND dw.build_id = $5 AND wp.state = 'active'",
        )
        .bind(&build.deployment.scope.organization_id)
        .bind(&build.deployment.scope.project_id)
        .bind(&build.deployment.scope.environment)
        .bind(&build.deployment.name)
        .bind(&build.build_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(Self::unavailable)?
        .try_get::<i64, _>("connected_workers")
        .map_err(Self::unavailable)?;
        build.connected_workers =
            u32::try_from(connected).map_err(|_| CoreError::DeploymentRegistryUnavailable)?;
        if build.state == BuildState::Registered && build.connected_workers > 0 {
            build.transition(BuildState::Ready, now)?;
        }
        build.updated_at = now;
        Self::upsert_build(&mut transaction, &build, now).await?;
        transaction.commit().await.map_err(Self::unavailable)?;
        Ok(build)
    }

    async fn list_builds(
        &self,
        _context: &NodeContext,
        scope: &ProductScope,
        limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        scope.validate()?;
        Self::list_build_rows(
            &mut *self
                .storage
                .pool
                .acquire()
                .await
                .map_err(Self::unavailable)?,
            scope,
            None,
            limit,
        )
        .await
    }

    async fn list_builds_page(
        &self,
        _context: &NodeContext,
        request: &DeploymentBuildPageRequest,
    ) -> Result<DeploymentBuildPage, CoreError> {
        request.scope.validate()?;
        let cursor = request
            .page_token
            .as_deref()
            .map(|token| DeploymentBuildCursor::decode(token, &request.scope))
            .transpose()?;
        Self::list_build_page_rows(
            &mut *self
                .storage
                .pool
                .acquire()
                .await
                .map_err(Self::unavailable)?,
            &request.scope,
            cursor.as_ref(),
            request.page_size,
        )
        .await
    }

    async fn list_all_builds(
        &self,
        _context: &NodeContext,
        organization_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        let limit = limit.clamp(1, MAX_DEPLOYMENT_BUILD_QUERY);
        let rows = sqlx::query(
            "SELECT b.build_json, b.state, b.revision,
                    COUNT(wp.worker_id)::BIGINT AS connected_workers
             FROM flektor_deployment_builds b
             LEFT JOIN flektor_deployment_workers dw
               ON dw.organization_id = b.organization_id
              AND dw.project_id = b.project_id AND dw.environment = b.environment
              AND dw.deployment_name = b.deployment_name AND dw.build_id = b.build_id
             LEFT JOIN flektor_worker_placements wp
               ON wp.worker_id = dw.worker_id AND wp.state = 'active'
             WHERE ($1::TEXT IS NULL OR b.organization_id = $1)
             GROUP BY b.build_json, b.state, b.revision,
                      b.organization_id, b.project_id, b.environment,
                      b.deployment_name, b.build_id
             ORDER BY b.organization_id, b.project_id, b.environment,
                      b.deployment_name, b.build_id LIMIT $2",
        )
        .bind(organization_id)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.storage.pool)
        .await
        .map_err(Self::unavailable)?;
        rows.into_iter()
            .map(|row| Self::build_row(&row).map(|(build, _, _)| build))
            .collect()
    }

    async fn get_builds(
        &self,
        _context: &NodeContext,
        deployment: &DeploymentId,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        deployment.validate()?;
        Self::list_build_rows(
            &mut *self
                .storage
                .pool
                .acquire()
                .await
                .map_err(Self::unavailable)?,
            &deployment.scope,
            Some(&deployment.name),
            MAX_DEPLOYMENT_BUILD_QUERY,
        )
        .await
    }

    async fn get_rollout_policy(
        &self,
        _context: &NodeContext,
        scope: &ProductScope,
        workflow_id: &str,
    ) -> Result<Option<RolloutPolicyRecord>, CoreError> {
        scope.validate()?;
        Self::policy_on(
            &mut *self
                .storage
                .pool
                .acquire()
                .await
                .map_err(Self::unavailable)?,
            scope,
            workflow_id,
            false,
        )
        .await
    }

    async fn set_rollout_policy(
        &self,
        context: &NodeContext,
        request: &SetRolloutPolicyRequest,
        identity: &DeploymentMutationIdentity,
    ) -> Result<RolloutPolicyRecord, CoreError> {
        request
            .validate()
            .map_err(|_| CoreError::RolloutPolicyInvalid)?;
        identity.validate()?;
        let fingerprint = Self::request_fingerprint(request)?;
        let now = context.authority_now();
        let mut transaction = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        Self::verify_membership(&mut transaction, identity, now).await?;
        Self::lock_policy(&mut transaction, &request.scope, &request.workflow_id).await?;
        if let Some((saved_fingerprint, receipt)) =
            Self::read_rollout_receipt(&mut transaction, &request.scope, &request.command_id)
                .await?
        {
            if saved_fingerprint != fingerprint.as_str() {
                return Err(CoreError::AdminCommandConflict);
            }
            transaction.commit().await.map_err(Self::unavailable)?;
            return Ok(receipt);
        }
        let current =
            Self::policy_on(&mut transaction, &request.scope, &request.workflow_id, true).await?;
        let actual_revision = current.as_ref().map_or(0, |record| record.revision);
        if actual_revision != request.expected_revision {
            return Err(CoreError::DeploymentRevisionConflict {
                expected: request.expected_revision,
                actual: actual_revision,
            });
        }
        Self::verify_policy_builds(
            &mut transaction,
            &request.scope,
            &request.workflow_id,
            &request.policy,
        )
        .await?;
        let record = RolloutPolicyRecord {
            scope: request.scope.clone(),
            workflow_id: request.workflow_id.clone(),
            revision: actual_revision.saturating_add(1),
            policy: request.policy.clone(),
            updated_at: now,
        };
        record
            .validate()
            .map_err(|_| CoreError::RolloutPolicyInvalid)?;
        let policy_json =
            serde_json::to_value(&record.policy).map_err(|_| CoreError::RolloutPolicyInvalid)?;
        sqlx::query(
            "INSERT INTO flektor_rollout_policies (
                organization_id, project_id, environment, workflow_id,
                revision, policy_json, updated_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (organization_id, project_id, environment, workflow_id)
             DO UPDATE SET revision = EXCLUDED.revision, policy_json = EXCLUDED.policy_json,
                           updated_at = EXCLUDED.updated_at",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.workflow_id)
        .bind(Self::counter(record.revision)?)
        .bind(Json(policy_json))
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(Self::unavailable)?;
        let receipt_json =
            serde_json::to_value(&record).map_err(|_| CoreError::DeploymentRegistryUnavailable)?;
        sqlx::query(
            "INSERT INTO flektor_rollout_command_receipts (
                organization_id, project_id, environment, command_id,
                fingerprint, receipt_json, created_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.command_id)
        .bind(fingerprint.as_str())
        .bind(Json(receipt_json))
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(Self::unavailable)?;
        transaction.commit().await.map_err(Self::unavailable)?;
        Ok(record)
    }

    async fn set_build_state(
        &self,
        context: &NodeContext,
        request: &SetBuildStateRequest,
        identity: &DeploymentMutationIdentity,
    ) -> Result<DeploymentBuild, CoreError> {
        request.validate()?;
        identity.validate()?;
        let fingerprint = Self::build_state_request_fingerprint(request)?;
        let now = context.authority_now();
        let scope = &request.deployment.scope;
        let mut transaction = self.storage.pool.begin().await.map_err(Self::unavailable)?;
        Self::verify_membership(&mut transaction, identity, now).await?;
        Self::lock_build_state_command(&mut transaction, scope, &request.command_id).await?;
        Self::ensure_deployment(&mut transaction, &request.deployment, now).await?;
        if let Some((saved_fingerprint, receipt)) =
            Self::read_build_state_receipt(&mut transaction, scope, &request.command_id).await?
        {
            if saved_fingerprint != fingerprint.as_str() {
                return Err(CoreError::AdminCommandConflict);
            }
            transaction.commit().await.map_err(Self::unavailable)?;
            return Ok(receipt);
        }
        let Some(mut build) =
            Self::load_build(&mut transaction, scope, &request.build_id, true).await?
        else {
            return Err(CoreError::BuildNotRegistered);
        };
        if build.deployment != request.deployment {
            return Err(CoreError::BuildNotRegistered);
        }
        let persisted_state = sqlx::query_scalar::<_, String>(
            "SELECT state FROM flektor_deployment_builds
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND deployment_name = $4 AND build_id = $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&request.deployment.name)
        .bind(&request.build_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(Self::unavailable)?;
        build.state = Self::state_from_row(&persisted_state)?;
        if build.revision != request.expected_revision {
            return Err(CoreError::DeploymentRevisionConflict {
                expected: request.expected_revision,
                actual: build.revision,
            });
        }
        if request.state == BuildState::Retired {
            let active_leases = sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*)::BIGINT FROM flektor_durable_activations a
                 JOIN flektor_deployment_workers dw
                   ON dw.worker_id = a.record_json #>> '{workerId}'
                 WHERE dw.organization_id = $1 AND dw.project_id = $2
                   AND dw.environment = $3 AND dw.deployment_name = $4
                   AND dw.build_id = $5 AND a.state IN ('leased', 'accepted')
                   AND a.lease_expires_at > $6",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(&request.deployment.name)
            .bind(&request.build_id)
            .bind(now)
            .fetch_one(&mut *transaction)
            .await
            .map_err(Self::unavailable)?;
            let active_executions = sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*)::BIGINT FROM flektor_executions
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND view_json #>> '{pins,deployment,buildId}' = $4
                   AND view_json #>> '{pins,deployment,deployment,name}' = $5
                   AND status NOT IN ('succeeded', 'compensated', 'failed', 'cancelled')",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(&request.build_id)
            .bind(&request.deployment.name)
            .fetch_one(&mut *transaction)
            .await
            .map_err(Self::unavailable)?;
            if active_leases > 0 || active_executions > 0 {
                return Err(CoreError::BuildInUse {
                    active_leases: u64::try_from(active_leases).unwrap_or(u64::MAX),
                    active_executions: u64::try_from(active_executions).unwrap_or(u64::MAX),
                });
            }
        }
        build.transition(request.state, now)?;
        Self::upsert_build_row(&mut transaction, &build, now).await?;
        Self::bump_deployment_revision(&mut transaction, &build, now).await?;
        let receipt_json =
            serde_json::to_value(&build).map_err(|_| CoreError::DeploymentRegistryUnavailable)?;
        sqlx::query(
            "INSERT INTO flektor_build_state_command_receipts (
                organization_id, project_id, environment, deployment_name, command_id,
                fingerprint, receipt_json, created_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&request.deployment.name)
        .bind(&request.command_id)
        .bind(fingerprint.as_str())
        .bind(Json(receipt_json))
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(Self::unavailable)?;
        transaction.commit().await.map_err(Self::unavailable)?;
        Ok(build)
    }

    async fn select_build(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        workflow_id: &str,
        key: &str,
    ) -> Result<Option<RolloutDecision>, CoreError> {
        scope.validate()?;
        if key.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "rollout selection key is invalid".into(),
            });
        }
        let Some(policy) = self.get_rollout_policy(context, scope, workflow_id).await? else {
            return Ok(None);
        };
        let policy_id = RolloutDecision::policy_id(scope, workflow_id);
        let bucket = RolloutDecision::stable_bucket(&policy_id, key);
        let build_id = policy
            .policy
            .select(bucket)
            .map_err(|_| CoreError::RolloutPolicyInvalid)?;
        let build = Self::load_build(
            &mut *self
                .storage
                .pool
                .acquire()
                .await
                .map_err(Self::unavailable)?,
            scope,
            build_id,
            false,
        )
        .await?
        .ok_or(CoreError::BuildNotRegistered)?;
        if !build
            .workflows
            .iter()
            .any(|workflow| workflow.workflow_id == workflow_id)
        {
            return Err(CoreError::RolloutPolicyInvalid);
        }
        if !build.state.accepts_new_starts() {
            return Err(CoreError::NoCompatibleBuild);
        }
        Ok(Some(RolloutDecision {
            deployment: build.deployment,
            build_id: build.build_id,
            policy_revision: policy.revision,
            bucket,
        }))
    }
}

#[cfg(test)]
mod tests {
    use flektor_contracts::domain::deployment::{BuildState, DeploymentBuild};

    #[test]
    fn registered_build_metadata_is_immutable() {
        // Arrange
        let existing = DeploymentBuild {
            state: BuildState::Ready,
            revision: 2,
            connected_workers: 1,
            ..serde_json::from_value(serde_json::json!({
                "deployment": {
                    "scope": {"organizationId": "org", "projectId": "project", "environment": "prod"},
                    "name": "default"
                },
                "buildId": "build-a",
                "contractDigest": "sha256:contract",
                "capabilities": [],
                "workflows": [],
                "protocolRange": {"min": "1.0.0", "max_exclusive": "2.0.0"},
                "state": "registered",
                "revision": 1,
                "connectedWorkers": 0,
                "createdAt": "2026-01-01T00:00:00Z",
                "updatedAt": "2026-01-01T00:00:00Z"
            }))
            .expect("build")
        };
        let mut changed = existing.clone();
        changed.state = BuildState::Registered;
        changed.revision = 1;
        changed.connected_workers = 0;

        // Act
        let same_identity = existing.immutable_matches(&changed);
        changed.contract_digest = "sha256:other".into();
        let changed_identity = existing.immutable_matches(&changed);

        // Assert
        assert!(same_identity);
        assert!(!changed_identity);
    }
}
