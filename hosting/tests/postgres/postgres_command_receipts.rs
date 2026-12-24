#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::fmt::Debug;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::deployment::{
    BuildState, DeploymentBuild, DeploymentId, RolloutPolicy, SetBuildStateRequest,
    SetRolloutPolicyRequest, SupportedWorkflow,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{RetentionPolicy, ScopeRetentionPolicy};
use flektor_contracts::domain::utils::{Version, VersionRange};
use flektor_contracts::ports::{
    ACTIVE_ACTIVE_ENGINE_CAPABILITY, ArchiveHoldRequest, ArchivePolicyWrite, ArchivePurgeRequest,
    ArchiveRestoreRequest, ArchiveStoreError, ArchiveStorePort, DeploymentMutationIdentity,
    DeploymentRegistryPort, ENGINE_CONTRACT_DIGEST, EngineActivation, EngineMembershipConfig,
    EngineMembershipPort, EngineRegistration, ScheduleMutation, ScheduleStorePort, ScheduleTarget,
    ScheduleWriteRequest,
};
use flektor_host::storage_postgres_implementation::{
    PostgresArchiveStore, PostgresDeploymentRegistry, PostgresMembership, PostgresModuleSet,
    PostgresScheduleControlStore, PostgresStorage,
};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::types::Json;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::ContainerAsync;

use crate::postgres_terminal_wakeups::{connect_with, start_database};

const ROLLOUT_BUILD: &str = "rollout-build";
const STATE_BUILD: &str = "state-build";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Command {
    WorkflowSchedule,
    RolloutPolicy,
    BuildState,
    RetentionPolicy,
    RetentionHold,
    ArchivePurge,
    ArchiveRestore,
}

impl Command {
    const ALL: [Self; 7] = [
        Self::WorkflowSchedule,
        Self::RolloutPolicy,
        Self::BuildState,
        Self::RetentionPolicy,
        Self::RetentionHold,
        Self::ArchivePurge,
        Self::ArchiveRestore,
    ];

    fn kind(self) -> &'static str {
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

    fn conflict(self) -> &'static str {
        match self {
            Self::WorkflowSchedule | Self::RolloutPolicy | Self::BuildState => {
                "AdminCommandConflict"
            }
            Self::RetentionPolicy => "RevisionConflict",
            Self::RetentionHold | Self::ArchivePurge | Self::ArchiveRestore => "CommandConflict",
        }
    }

    fn is_per_execution(self) -> bool {
        matches!(self, Self::ArchivePurge | Self::ArchiveRestore)
    }

    fn execution(self, step: u64) -> ExecutionRef {
        ExecutionRef::new(format!("{}-{step}", self.kind()), "run-1").expect("execution")
    }
}

/// One request. `step` counts the earlier commands of the same kind that changed the scope.
#[derive(Clone, Copy, Debug)]
struct Attempt<'a> {
    scope: &'a ProductScope,
    command_id: &'a str,
    step: u64,
    altered: bool,
}

struct Fixture {
    _container: ContainerAsync<Postgres>,
    storage: PostgresStorage,
    identity: DeploymentMutationIdentity,
    now: DateTime<Utc>,
}

impl Fixture {
    async fn start(scopes: &[&ProductScope]) -> Option<Self> {
        let (container, dsn) = start_database().await?;
        let storage = connect_with(&dsn, PostgresModuleSet::all()).await;
        storage.migrate_schema().await.expect("install modules");
        let fixture = Self {
            identity: Self::activate_engine(&storage).await,
            _container: container,
            storage,
            now: Utc::now(),
        };
        for scope in scopes {
            fixture.seed_builds(scope).await;
            for command in Command::ALL {
                if command.is_per_execution() {
                    for step in 0..3 {
                        fixture.seed_archive(scope, &command.execution(step)).await;
                    }
                }
            }
        }
        Some(fixture)
    }

    async fn activate_engine(storage: &PostgresStorage) -> DeploymentMutationIdentity {
        let context = NodeContext::new();
        let membership =
            PostgresMembership::new(storage.clone(), EngineMembershipConfig::default())
                .expect("membership config");
        let registration = EngineRegistration {
            cluster_id: "receipts-cluster".into(),
            instance_id: "receipts-engine/boot-1".into(),
            pod_uid: None,
            process_boot_id: "boot-1".into(),
            engine_version: "1.0.0".into(),
            contract_digest: ENGINE_CONTRACT_DIGEST.into(),
            capabilities: [ACTIVE_ACTIVE_ENGINE_CAPABILITY.into()].into(),
            claim_capacity: 4,
            registration_nonce: "receipts-registration-1".into(),
        };
        let starting = membership
            .register(&context, registration.clone())
            .await
            .expect("register engine");
        let active = membership
            .activate(
                &context,
                EngineActivation {
                    instance_id: registration.instance_id.clone(),
                    epoch: starting.epoch,
                    expected_revision: starting.revision,
                },
            )
            .await
            .expect("activate engine");
        DeploymentMutationIdentity {
            engine_instance_id: registration.instance_id,
            engine_epoch: active.epoch,
        }
    }

    fn deployment(scope: &ProductScope) -> DeploymentId {
        DeploymentId::new(scope.clone(), "default").expect("deployment")
    }

    async fn seed_builds(&self, scope: &ProductScope) {
        sqlx::query(
            "INSERT INTO flektor_deployments
             (organization_id, project_id, environment, deployment_name, revision,
              created_at, updated_at)
             VALUES ($1, $2, $3, 'default', 1, $4, $4)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(self.now)
        .execute(self.storage.pool())
        .await
        .expect("seed deployment");
        for (build_id, state, state_name) in [
            (ROLLOUT_BUILD, BuildState::Ready, "ready"),
            (STATE_BUILD, BuildState::Registered, "registered"),
        ] {
            let build = DeploymentBuild {
                deployment: Self::deployment(scope),
                build_id: build_id.into(),
                contract_digest: format!("sha256:{}", "a".repeat(64)),
                capabilities: Default::default(),
                workflows: vec![SupportedWorkflow {
                    workflow_id: "orders".into(),
                    version: "1.0.0".into(),
                    manifest_digest: format!("sha256:{}", "b".repeat(64)),
                }],
                protocol_range: VersionRange::new(Version::new(1, 0, 0), Version::new(2, 0, 0)),
                state,
                revision: 1,
                connected_workers: 0,
                created_at: self.now,
                updated_at: self.now,
            };
            sqlx::query(
                "INSERT INTO flektor_deployment_builds
                 (organization_id, project_id, environment, deployment_name, build_id,
                  contract_digest, state, revision, build_json, created_at, updated_at)
                 VALUES ($1, $2, $3, 'default', $4, $5, $6, 1, $7, $8, $8)",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(build_id)
            .bind(&build.contract_digest)
            .bind(state_name)
            .bind(Json(&build))
            .bind(self.now)
            .execute(self.storage.pool())
            .await
            .expect("seed build");
        }
    }

    fn manifest_digest() -> String {
        format!("sha256:{}", "c".repeat(64))
    }

    async fn seed_archive(&self, scope: &ProductScope, execution: &ExecutionRef) {
        sqlx::query(
            "INSERT INTO flektor_archives
             (organization_id, project_id, environment, execution_id, run_id, archive_id, state,
              revision, fence, manifest_digest, manifest_json, manifest_artifact_json, read_point,
              updated_at, created_at, archived_at, last_verified_at)
             VALUES ($1, $2, $3, $4, $5, $6, 'archived', 1, 1, $7, '{}'::jsonb, '{}'::jsonb, 0,
                     $8, $8, $8, $8)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(format!("{}/{execution}", scope.canonical_key()))
        .bind(Self::manifest_digest())
        .bind(self.now)
        .execute(self.storage.pool())
        .await
        .expect("seed archive");
    }

    /// Applies a command and returns its serialized receipt, or the name of its error.
    async fn apply(&self, command: Command, attempt: Attempt<'_>) -> Result<Value, String> {
        fn outcome<T: Serialize, E: Debug>(result: Result<T, E>) -> Result<Value, String> {
            result
                .map(|receipt| serde_json::to_value(receipt).expect("serialize receipt"))
                .map_err(|error| format!("{error:?}"))
        }

        let deployments =
            PostgresDeploymentRegistry::new(self.storage.clone()).expect("selected schema module");
        let archives =
            PostgresArchiveStore::new(self.storage.clone()).expect("selected schema module");
        let context = NodeContext::new();
        let scope = attempt.scope.clone();
        let command_id = attempt.command_id.to_owned();
        let expected_revision = if attempt.altered { 99 } else { attempt.step };
        let manifest_digest = if attempt.altered {
            format!("sha256:{}", "d".repeat(64))
        } else {
            Self::manifest_digest()
        };
        match command {
            Command::WorkflowSchedule => outcome::<_, CoreError>(
                PostgresScheduleControlStore::new(self.storage.clone())
                    .expect("selected schema module")
                    .apply_schedule_write(
                        ScheduleWriteRequest {
                            scope,
                            schedule_id: format!("schedule-{}", attempt.step),
                            command_id,
                            fingerprint: format!("altered-{}", attempt.altered),
                            expected_revision: 0,
                            principal: "receipt-operator".into(),
                            mutation: ScheduleMutation::Create {
                                workflow_id: "orders".into(),
                                target: ScheduleTarget::Version {
                                    version: "1.0.0".into(),
                                },
                                spec: json!({
                                    "expression": {"kind": "interval", "everyMs": 60_000},
                                    "timezone": "UTC"
                                }),
                                next_run_at: self.now + ChronoDuration::hours(1),
                            },
                        },
                        self.now,
                    )
                    .await,
            ),
            Command::RolloutPolicy => outcome::<_, CoreError>(
                deployments
                    .set_rollout_policy(
                        &context,
                        &SetRolloutPolicyRequest {
                            scope,
                            workflow_id: "orders".into(),
                            expected_revision,
                            command_id,
                            policy: RolloutPolicy::Pinned {
                                build_id: ROLLOUT_BUILD.into(),
                            },
                        },
                        &self.identity,
                    )
                    .await,
            ),
            Command::BuildState => outcome::<_, CoreError>(
                deployments
                    .set_build_state(
                        &context,
                        &SetBuildStateRequest {
                            deployment: Self::deployment(attempt.scope),
                            build_id: STATE_BUILD.into(),
                            state: if attempt.step == 0 {
                                BuildState::Ready
                            } else {
                                BuildState::Draining
                            },
                            expected_revision: expected_revision + 1,
                            command_id,
                        },
                        &self.identity,
                    )
                    .await,
            ),
            Command::RetentionPolicy => outcome::<_, ArchiveStoreError>(
                archives
                    .write_scope_policy(
                        ArchivePolicyWrite {
                            policy: ScopeRetentionPolicy {
                                scope,
                                base: RetentionPolicy::default(),
                                archive_after: None,
                                archive_keep: None,
                                receipts: None,
                                index: None,
                                artifacts: None,
                            },
                            expected_revision: (expected_revision > 0).then_some(expected_revision),
                            command_id,
                        },
                        self.now,
                    )
                    .await,
            ),
            Command::RetentionHold => outcome::<_, ArchiveStoreError>(
                archives
                    .set_retention_hold(ArchiveHoldRequest {
                        scope,
                        execution: Some(command.execution(attempt.step)),
                        command_id,
                        held: true,
                        reason: format!("altered-{}", attempt.altered),
                        now: self.now,
                    })
                    .await,
            ),
            Command::ArchivePurge => outcome::<_, ArchiveStoreError>(
                archives
                    .purge_archived(ArchivePurgeRequest {
                        scope,
                        execution: command.execution(attempt.step),
                        command_id,
                        manifest_digest,
                        verified_at: self.now + ChronoDuration::seconds(1),
                        verified_within: Duration::from_secs(3600),
                        now: self.now + ChronoDuration::seconds(1),
                    })
                    .await
                    .map(|purge| purge.expect("no purge blocker")),
            ),
            Command::ArchiveRestore => outcome::<_, ArchiveStoreError>(
                archives
                    .mark_archive_restored(ArchiveRestoreRequest {
                        scope,
                        execution: command.execution(attempt.step),
                        command_id,
                        manifest_digest,
                        now: self.now,
                    })
                    .await,
            ),
        }
    }

    async fn stored_receipts(&self, scope: &ProductScope, command: Command) -> i64 {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_command_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND kind = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command.kind())
        .fetch_one(self.storage.pool())
        .await
        .expect("count command receipts")
    }
}

/// Splits a receipt into its content and its duplicate flag, which some kinds do not have.
fn split_duplicate(receipt: Result<Value, String>) -> (Value, Option<bool>) {
    let mut receipt = receipt.expect("command receipt");
    let duplicate = receipt
        .as_object_mut()
        .expect("receipt object")
        .remove("duplicate")
        .map(|duplicate| duplicate.as_bool().expect("duplicate flag"));
    (receipt, duplicate)
}

#[tokio::test]
async fn every_command_kind_replays_its_receipt_and_rejects_another_fingerprint() {
    // Arrange
    let scopes = [
        ProductScope::new("tenant-a", "orders", "prod").expect("scope"),
        ProductScope::new("tenant-b", "orders", "prod").expect("other scope"),
    ];
    let Some(fixture) = Fixture::start(&[&scopes[0], &scopes[1]]).await else {
        return;
    };

    for scope in &scopes {
        for command in Command::ALL {
            // The same two command IDs serve every kind and both scopes.
            let shared = Attempt {
                scope,
                command_id: "shared-command",
                step: 0,
                altered: false,
            };
            let concurrent = Attempt {
                command_id: "concurrent-command",
                step: 1,
                ..shared
            };

            // Act
            let first = fixture.apply(command, shared).await;
            let retry = fixture.apply(command, shared).await;
            let altered = fixture
                .apply(
                    command,
                    Attempt {
                        altered: true,
                        ..shared
                    },
                )
                .await;
            let (left, right) = tokio::join!(
                fixture.apply(command, concurrent),
                fixture.apply(command, concurrent)
            );
            let stored = fixture.stored_receipts(scope, command).await;

            // Assert
            let (first, first_duplicate) = split_duplicate(first);
            let (retry, retry_duplicate) = split_duplicate(retry);
            assert_eq!(retry, first, "{command:?}");
            assert_ne!(first_duplicate, Some(true), "{command:?}");
            assert_ne!(retry_duplicate, Some(false), "{command:?}");
            assert_eq!(
                altered.expect_err("another fingerprint"),
                command.conflict(),
                "{command:?}"
            );
            let (left, left_duplicate) = split_duplicate(left);
            let (right, right_duplicate) = split_duplicate(right);
            assert_eq!(left, right, "{command:?}");
            assert_ne!(left, first, "{command:?}");
            assert_eq!(
                left_duplicate.is_some(),
                left_duplicate != right_duplicate,
                "{command:?}"
            );
            assert_eq!(stored, 2, "{command:?}");
        }
    }
}

#[tokio::test]
async fn one_command_id_purges_and_restores_two_executions() {
    // Arrange
    let scope = ProductScope::new("tenant-a", "orders", "prod").expect("scope");
    let Some(fixture) = Fixture::start(&[&scope]).await else {
        return;
    };

    for command in [Command::ArchivePurge, Command::ArchiveRestore] {
        let first = Attempt {
            scope: &scope,
            command_id: "shared-command",
            step: 0,
            altered: false,
        };

        // Act
        let first_receipt = fixture.apply(command, first).await;
        let second_receipt = fixture.apply(command, Attempt { step: 1, ..first }).await;

        // Assert
        for (step, receipt) in [(0, first_receipt), (1, second_receipt)] {
            let (receipt, duplicate) = split_duplicate(receipt);
            assert_eq!(receipt["execution"], json!(command.execution(step)));
            assert_eq!(duplicate, Some(false));
        }
        assert_eq!(fixture.stored_receipts(&scope, command).await, 2);
    }
}

#[tokio::test]
async fn organization_removal_deletes_only_schedule_receipts() {
    // Arrange
    let removed = ProductScope::new("tenant-a", "orders", "prod").expect("scope");
    let kept = ProductScope::new("tenant-b", "orders", "prod").expect("other scope");
    let Some(fixture) = Fixture::start(&[&removed, &kept]).await else {
        return;
    };
    for scope in [&removed, &kept] {
        for command in Command::ALL {
            fixture
                .apply(
                    command,
                    Attempt {
                        scope,
                        command_id: "shared-command",
                        step: 0,
                        altered: false,
                    },
                )
                .await
                .expect("apply command");
        }
    }

    // Act
    let schedules = PostgresScheduleControlStore::new(fixture.storage.clone())
        .expect("selected schema module")
        .remove_organization_schedules(&removed.organization_id)
        .await
        .expect("remove organization schedules");

    // Assert
    assert_eq!(schedules, 1);
    for command in Command::ALL {
        let expected = i64::from(command != Command::WorkflowSchedule);
        assert_eq!(
            fixture.stored_receipts(&removed, command).await,
            expected,
            "{command:?}"
        );
        assert_eq!(
            fixture.stored_receipts(&kept, command).await,
            1,
            "{command:?}"
        );
    }
}
