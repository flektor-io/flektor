#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::time::Duration as TimeDuration;
use std::{path::PathBuf, sync::Arc};

use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{
    context::{
        Capability, DefinitionHash, ExecutionRef, InvocationId, NodeContext, ProductScope,
        TransitionId, WorkerDescriptor, WorkerSelector, WorkerState,
    },
    deployment::{
        BuildState, DeploymentBuild, DeploymentId, DeploymentRegistryLimits, RolloutBuildWeight,
        RolloutDecision, RolloutPolicy, SetBuildStateRequest, SetRolloutPolicyRequest,
        SupportedWorkflow,
    },
    error::{CoreError, ErrorCode, ErrorPhase, FlektorError},
    node::NodeDefinition,
    state::{
        ExecutionView, FeatureDecisionSnapshot, FencingToken, Job, JobKind, JobNodeRef,
        NORMALIZED_SCHEMA_VERSION, StreamRunPhase, StreamRunState,
    },
    utils::{Version, VersionRange},
    workflow::{
        DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance, ExecutionBinding,
        MigrationPlan, MigrationPlanStatus, Workflow, WorkflowDocument, WorkflowProgram,
        WorkflowRegistration, WorkflowStatus,
    },
};
use flektor_contracts::durable_signals::UpdateCompletion;
use flektor_contracts::ports::ResourceLifecycle;
use flektor_contracts::ports::{
    ACTIVE_ACTIVE_ENGINE_CAPABILITY, ActivationCompletion, ActivationIntent, ActivationOutcome,
    ActivationReceipt, CircuitBreakerDecisionStore, ControlReceiptClaimOutcome,
    ControlReceiptClaimRequest, ControlReceiptCommit, ControlReceiptIdentity,
    DeploymentBuildPageRequest, DeploymentMutationIdentity, DeploymentRegistryPort,
    DurableActivationCancelRequest, DurableActivationClaimRequest, DurableActivationError,
    DurableActivationPort, DurableActivationReconcileRequest, DurableActivationReleaseRequest,
    DurableActivationRenewal, DurableActivationState, ENGINE_CONTRACT_DIGEST, Effects,
    EngineActivation, EngineDrainRequest, EngineHeartbeat, EngineMembershipConfig,
    EngineMembershipPort, EngineMembershipQuery, EngineMembershipState, EngineRegistration,
    EngineTermination, ExecutionClaimsAndGatesStore, ExecutionControlReceiptStore,
    ExecutionFlowControlStore, ExecutionJournalStore, InvocationOutcome, LockAcquireRequest,
    LockAcquireResult, LockPort, MessageUpdateCompletionCommit, NodeClaimRequest, PlacementPort,
    ResourceLockFence, ScheduleRequest, SchedulerAdapter, SemanticCommitRequest, StartRequest,
    TransitionDelta, WorkerActivationReference,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use sqlx::{Row, postgres::PgPoolOptions, types::Json};
use testcontainers_modules::postgres::Postgres;

use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_host::storage_postgres_implementation::{
    PostgresDeploymentRegistry, PostgresDurableActivationStore, PostgresLockPort,
    PostgresMembership, PostgresMigrator, PostgresModule, PostgresModuleSet, PostgresOptions,
    PostgresPlacement, PostgresScheduler, PostgresStorage, PostgresStorageError, PostgresTls,
    TlsMode,
};

const RESTORE_FIXTURE: &str = include_str!("../fixtures/restore_point.sql");

struct TestSecretResolver {
    dsn: String,
}

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != "postgres/test-dsn" {
            return Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            ));
        }
        Ok(self.dsn.as_bytes().to_vec())
    }
}

#[derive(Clone)]
struct ExecutionListCase {
    execution_id: String,
    workflow_id: String,
    status: WorkflowStatus,
}

impl ExecutionListCase {
    fn new(execution_id: &str, workflow_id: &str, status: WorkflowStatus) -> Self {
        Self {
            execution_id: execution_id.into(),
            workflow_id: workflow_id.into(),
            status,
        }
    }

    fn view(&self, scope: &ProductScope) -> ExecutionView {
        let execution = ExecutionRef::new(&self.execution_id, "run-0").expect("execution ref");
        let mut view = execution_view(&execution, scope.clone());
        view.metadata.workflow_id.clone_from(&self.workflow_id);
        view.status = self.status;
        view
    }
}

fn execution_view(execution: &ExecutionRef, scope: ProductScope) -> ExecutionView {
    let snapshot = FeatureDecisionSnapshot::empty();
    let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
        "execution": execution,
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": snapshot,
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {"node-a": "invocation-a"},
        "metadata": {
            "namespace": "test",
            "environment": "integration",
            "workflowId": "postgres-conformance",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view");
    view.definition = Arc::new(WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "postgres-conformance".into(),
            ..Workflow::default()
        },
        Vec::new(),
    ));
    let source_artifact =
        DefinitionArtifact::from_workflow_document(&view.definition, DefinitionProvenance::local());
    view.definition_hash =
        DefinitionHash::new(source_artifact.digest.as_str()).expect("definition artifact hash");
    view.pins.definition = Some(
        ExecutionBinding::new(
            scope.clone(),
            "postgres-conformance",
            Version::new(1, 0, 0),
            source_artifact.digest,
        )
        .expect("source definition pin"),
    );
    view.metadata.execution = view.execution.clone();
    view.metadata.scope = scope;
    view.metadata.now = Some(Utc::now());
    view
}

fn execution_node_context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope.clone_from(scope);
    context.execution.execution = execution.clone();
    context
}

async fn circuit_breaker_admissions_are_idempotent_and_bound_to_the_policy(
    store: &PostgresStorage,
    execution_context: &NodeContext,
) {
    // Arrange
    let mut execution_context = execution_context.clone();
    execution_context.execution.invocation_id = "breaker-invocation".into();
    let fingerprint = format!("sha256:{}", "a".repeat(64));

    // Act
    let initial = store
        .resolve_admission(&execution_context, &fingerprint, None)
        .await
        .expect("read missing decision");
    let admitted = store
        .resolve_admission(&execution_context, &fingerprint, Some(true))
        .await
        .expect("persist initial decision");
    let replayed = store
        .resolve_admission(&execution_context, &fingerprint, Some(false))
        .await
        .expect("reuse durable decision despite changed proposal");
    let conflict = store
        .resolve_admission(
            &execution_context,
            &format!("sha256:{}", "b".repeat(64)),
            Some(false),
        )
        .await;

    // Assert
    assert_eq!(initial, None);
    assert_eq!(admitted, Some(true));
    assert_eq!(replayed, Some(true));
    assert!(matches!(conflict, Err(CoreError::ExecutionConflict)));
}

async fn workflow_call_parent_links_are_durable_and_closed_parents_reject_new_children(
    store: &PostgresStorage,
    scope: &ProductScope,
) {
    let parent = ExecutionRef::new("workflow-call-parent", "run-0").expect("parent");
    let child = ExecutionRef::new("workflow-call-child", "run-0").expect("child");
    let parent_context = execution_node_context(scope, &parent);
    store
        .start(
            &parent_context,
            StartRequest::new(execution_view(&parent.clone(), scope.clone()), Vec::new()),
        )
        .await
        .expect("start workflow-call parent");

    let mut child_view = execution_view(&child.clone(), scope.clone());
    child_view.metadata.parent_execution = Some(parent.clone());
    child_view.metadata.invocation_id = "workflow-call:parent-call".into();
    child_view.metadata.workflow_call_depth = 1;
    let child_context = execution_node_context(scope, &child);
    store
        .start(&child_context, StartRequest::new(child_view, Vec::new()))
        .await
        .expect("start workflow-call child");

    let children = store
        .list_workflow_call_child_page(&parent_context, &parent, None, 16)
        .await
        .expect("query workflow-call children");
    assert_eq!(
        children
            .executions
            .iter()
            .map(|view| view.execution.clone())
            .collect::<Vec<_>>(),
        vec![child]
    );

    sqlx::query(
        "UPDATE flektor_executions
         SET status = 'cancelled',
             view_json = jsonb_set(
                 jsonb_set(view_json, '{status}', to_jsonb('cancelled'::text), TRUE),
                 '{control,cancellationRequested}', 'true'::jsonb, TRUE)
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(parent.execution_id.as_str())
    .bind(parent.run_id.as_str())
    .execute(store.pool())
    .await
    .expect("mark parent cancelled for the start-race check");

    let late_child = ExecutionRef::new("workflow-call-late-child", "run-0").expect("late child");
    let mut late_child_view = execution_view(&late_child.clone(), scope.clone());
    late_child_view.metadata.parent_execution = Some(parent);
    late_child_view.metadata.invocation_id = "workflow-call:late-call".into();
    late_child_view.metadata.workflow_call_depth = 1;
    let late_child_context = execution_node_context(scope, &late_child);
    let error = store
        .start(
            &late_child_context,
            StartRequest::new(late_child_view, Vec::new()),
        )
        .await
        .expect_err("cancelled parent must reject a later workflow call");
    assert!(matches!(error, CoreError::PolicyRejected { .. }));
}

fn claim_request(execution: &ExecutionRef, owner: &str) -> NodeClaimRequest {
    NodeClaimRequest {
        execution: execution.clone(),
        node: "node-a".into(),
        invocation_id: "invocation-a".into(),
        generation: 1,
        owner_id: owner.into(),
        engine_instance_id: Some(owner.into()),
        engine_epoch: Some(1),
        fencing_token: None,
        now: Utc::now(),
        lease_duration: TimeDuration::from_secs(30),
    }
}

fn activation_intent(activation_id: &str) -> ActivationIntent {
    ActivationIntent {
        activation_id: activation_id.into(),
        idempotency_key: activation_id.into(),
        task: br#"{"kind":"postgres-conformance"}"#.to_vec(),
        queue: "default".into(),
        worker_id: Some("worker-a".into()),
        deadline_ms: 30_000,
        correlation_id: None,
        attempt: 1,
        manifest_digest: None,
        required_capabilities: Default::default(),
        required_ports: Default::default(),
        deployment_pin: None,
    }
}

fn activation_claim(activation_id: &str, session_id: &str) -> DurableActivationClaimRequest {
    DurableActivationClaimRequest {
        worker_id: "worker-a".into(),
        worker_instance_id: "worker-instance-a".into(),
        session_id: session_id.into(),
        engine_instance_id: "engine-a".into(),
        engine_epoch: 1,
        activation_id: Some(activation_id.into()),
        queue: "default".into(),
        available_slots: 1,
        lease_duration_ms: 30_000,
    }
}

async fn commit_requires_a_current_membership_epoch(store: &PostgresStorage) {
    // Arrange
    let membership_scope =
        ProductScope::new("membership-org", "postgres", "integration").expect("scope");
    let engine_context = NodeContext::new();
    let membership = PostgresMembership::new(store.clone(), EngineMembershipConfig::default())
        .expect("membership config");
    let registration = EngineRegistration {
        cluster_id: "integration-cluster".into(),
        instance_id: "engine-current/boot-current".into(),
        pod_uid: None,
        process_boot_id: "boot-current".into(),
        engine_version: "1.0.0".into(),
        contract_digest: ENGINE_CONTRACT_DIGEST.into(),
        capabilities: [ACTIVE_ACTIVE_ENGINE_CAPABILITY.into()]
            .into_iter()
            .collect(),
        claim_capacity: 4,
        registration_nonce: "membership-current".into(),
    };
    let starting = membership
        .register(&engine_context, registration.clone())
        .await
        .expect("register engine");
    let active = membership
        .activate(
            &engine_context,
            EngineActivation {
                instance_id: registration.instance_id.clone(),
                epoch: starting.epoch,
                expected_revision: starting.revision,
            },
        )
        .await
        .expect("activate engine");
    let execution = ExecutionRef::new("membership-current", "run-0").expect("execution");
    let execution_context = execution_node_context(&membership_scope, &execution);
    store
        .start(
            &execution_context,
            StartRequest::new(
                execution_view(&execution, membership_scope.clone()),
                Vec::new(),
            ),
        )
        .await
        .expect("start current-membership execution");
    let before = store
        .load(&execution_context, &execution)
        .await
        .expect("load execution")
        .expect("started execution");
    let mut after = before.clone();
    after.revision += 1;
    after.status = WorkflowStatus::Paused;
    after.metadata.now = Some(Utc::now());
    let mut current_delta = TransitionDelta::from_transition(
        &before,
        &after,
        "current-membership-commit",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("build current-membership transition");
    current_delta.engine_instance_id = Some(registration.instance_id.clone());
    current_delta.engine_epoch = Some(active.epoch);

    // Act
    let current_commit = store
        .commit_delta(&execution_context, current_delta, Effects::default())
        .await;

    // Assert
    assert!(current_commit.is_ok());

    // Arrange
    let placement = PostgresPlacement::new(store.clone()).expect("selected schema module");
    let worker_observed_at = Utc::now() - chrono::Duration::minutes(2);
    let worker: WorkerDescriptor = serde_json::from_value(json!({
        "workerId": "placement-worker",
        "generation": 1,
        "lastObservedAt": worker_observed_at,
        "engineInstanceId": registration.instance_id,
        "engineEpoch": active.epoch
    }))
    .expect("worker descriptor");
    let wrong_engine_worker: WorkerDescriptor = serde_json::from_value(json!({
        "workerId": "placement-wrong-engine",
        "generation": 1,
        "lastObservedAt": Utc::now(),
        "engineInstanceId": "engine-not-current",
        "engineEpoch": active.epoch
    }))
    .expect("worker descriptor with wrong engine");
    let selector = WorkerSelector::default();
    placement
        .register(&engine_context, worker.clone())
        .await
        .expect("persist placement");
    placement
        .register(&engine_context, wrong_engine_worker)
        .await
        .expect("persist placement with an unrelated engine");
    let registered_descriptor = placement
        .descriptor(&engine_context, "placement-worker")
        .await
        .expect("read worker descriptor");
    let registered_workers = placement
        .workers(&engine_context)
        .await
        .expect("list worker descriptors");
    let wrong_engine_descriptor = placement
        .descriptor(&engine_context, "placement-wrong-engine")
        .await
        .expect("read worker descriptor with an unrelated engine");

    // Act
    let initial_candidates = placement
        .candidates(&engine_context, &selector)
        .await
        .expect("read placement candidates");
    placement
        .set_draining(&engine_context, "placement-worker", true)
        .await
        .expect("drain placement worker");
    let draining_candidates = placement
        .candidates(&engine_context, &selector)
        .await
        .expect("exclude draining worker");
    placement
        .observe_capacity(
            &engine_context,
            "placement-worker",
            2,
            1,
            false,
            worker_observed_at,
        )
        .await
        .expect("refresh worker capacity");
    let stale = placement
        .scan_stale(&engine_context, Utc::now(), TimeDuration::from_secs(60))
        .await
        .expect("scan stale workers");
    let recovered_worker = placement
        .recover_stale(
            &engine_context,
            "placement-worker",
            worker.generation,
            Utc::now(),
        )
        .await
        .expect("fence stale worker generation");
    let replacement = WorkerDescriptor {
        generation: recovered_worker.generation,
        state: WorkerState::Active,
        available_slots: 2,
        last_observed_at: Utc::now(),
        ..recovered_worker.clone()
    };
    placement
        .register(&engine_context, replacement)
        .await
        .expect("register replacement generation");
    let replacement_candidates = placement
        .candidates(&engine_context, &selector)
        .await
        .expect("select replacement worker");
    placement
        .notify_on_compatible(&engine_context, &selector.fingerprint(), &selector)
        .await
        .expect("notify compatible placement listeners");

    // Assert
    assert!(registered_descriptor.is_some());
    assert_eq!(registered_workers.len(), 2);
    assert!(wrong_engine_descriptor.is_none());
    assert_eq!(initial_candidates.len(), 1);
    assert!(draining_candidates.is_empty());
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].state, WorkerState::Stale);
    assert_eq!(recovered_worker.generation, 2);
    assert_eq!(recovered_worker.state, WorkerState::Unavailable);
    assert_eq!(replacement_candidates.len(), 1);

    // Arrange
    let duplicate_registration = membership
        .register(&engine_context, registration.clone())
        .await
        .expect("idempotent registration");
    let stale_revision = duplicate_registration.revision;
    let heartbeat = membership
        .heartbeat(
            &engine_context,
            EngineHeartbeat {
                instance_id: registration.instance_id.clone(),
                epoch: active.epoch,
                available_capacity: 3,
                in_flight: 1,
            },
        )
        .await
        .expect("renew engine lease");
    let drain_request = EngineDrainRequest {
        instance_id: registration.instance_id.clone(),
        epoch: active.epoch,
        expected_revision: heartbeat.revision,
        deadline_at: None,
        idempotency_key: "membership-drain".into(),
    };

    // Act
    let draining = membership
        .begin_drain(&engine_context, drain_request.clone())
        .await
        .expect("start engine drain");
    let repeated_drain = membership
        .begin_drain(&engine_context, drain_request)
        .await
        .expect("retry engine drain");
    let terminated = membership
        .terminate(
            &engine_context,
            EngineTermination {
                instance_id: registration.instance_id.clone(),
                epoch: active.epoch,
                expected_revision: draining.revision,
            },
        )
        .await
        .expect("terminate engine");
    let terminated_members = membership
        .list(
            &engine_context,
            EngineMembershipQuery {
                cluster_id: Some("integration-cluster".into()),
                states: [EngineMembershipState::Terminated].into_iter().collect(),
                limit: 10,
            },
        )
        .await
        .expect("list terminated members");

    // Assert
    assert_eq!(duplicate_registration.epoch, active.epoch);
    assert!(heartbeat.revision > stale_revision);
    assert_eq!(draining.state, EngineMembershipState::Draining);
    assert_eq!(repeated_drain, draining);
    assert_eq!(terminated.state, EngineMembershipState::Terminated);
    assert!(
        terminated_members
            .iter()
            .any(|member| member.registration.instance_id == registration.instance_id)
    );

    // Arrange
    let expired_registration = EngineRegistration {
        instance_id: "engine-expired/boot-expired".into(),
        process_boot_id: "boot-expired".into(),
        registration_nonce: "membership-expired".into(),
        ..registration
    };
    let starting = membership
        .register(&engine_context, expired_registration.clone())
        .await
        .expect("register second engine");
    let active = membership
        .activate(
            &engine_context,
            EngineActivation {
                instance_id: expired_registration.instance_id.clone(),
                epoch: starting.epoch,
                expected_revision: starting.revision,
            },
        )
        .await
        .expect("activate second engine");
    let expired_execution = ExecutionRef::new("membership-expired", "run-0").expect("execution");
    let expired_context = execution_node_context(&membership_scope, &expired_execution);
    store
        .start(
            &expired_context,
            StartRequest::new(
                execution_view(&expired_execution.clone(), membership_scope.clone()),
                Vec::new(),
            ),
        )
        .await
        .expect("start expired-membership execution");
    let before = store
        .load(&expired_context, &expired_execution)
        .await
        .expect("load execution")
        .expect("started execution");
    let mut after = before.clone();
    after.revision += 1;
    after.status = WorkflowStatus::Paused;
    after.metadata.now = Some(Utc::now());
    let mut expired_delta = TransitionDelta::from_transition(
        &before,
        &after,
        "expired-membership-commit",
        expired_execution.clone(),
        None,
        None,
        None,
    )
    .expect("build expired-membership transition");
    expired_delta.engine_instance_id = Some(expired_registration.instance_id.clone());
    expired_delta.engine_epoch = Some(active.epoch);
    sqlx::query(
        "UPDATE flektor_engine_membership
         SET expires_at = clock_timestamp() - interval '1 second'
         WHERE instance_id = $1",
    )
    .bind(&expired_registration.instance_id)
    .execute(store.pool())
    .await
    .expect("expire engine membership");

    // Act
    let expired_commit = store
        .commit_delta(&expired_context, expired_delta, Effects::default())
        .await;
    let recovered = membership
        .recover_stale(&engine_context, 10)
        .await
        .expect("recover expired member");
    let stale_members = membership
        .list(
            &engine_context,
            EngineMembershipQuery {
                cluster_id: Some("integration-cluster".into()),
                states: [EngineMembershipState::Stale].into_iter().collect(),
                limit: 10,
            },
        )
        .await
        .expect("list stale members");

    // Assert
    assert!(matches!(expired_commit, Err(CoreError::InvalidFencing)));
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].instance_id, expired_registration.instance_id);
    assert!(
        stale_members
            .iter()
            .any(|member| member.registration.instance_id == expired_registration.instance_id)
    );
}

async fn deployment_registry_is_shared_and_fenced(
    first_host: &PostgresStorage,
    second_host: &PostgresStorage,
) {
    // Arrange
    let deployment_fixture: Value = serde_json::from_str(include_str!(
        "../../../contracts/1.0.0/fixtures/deployment-admin-conformance.json"
    ))
    .expect("deployment lifecycle fixture");
    let rejections = &deployment_fixture["rejections"];
    let context = NodeContext::new();
    let scope = ProductScope::new("deployment-org", "orders", "prod").expect("scope");
    let membership_config = EngineMembershipConfig {
        lease_ms: 60_000,
        ..EngineMembershipConfig::default()
    };
    let membership = PostgresMembership::new(first_host.clone(), membership_config.clone())
        .expect("membership config");
    let registration = EngineRegistration {
        cluster_id: "deployment-cluster".into(),
        instance_id: "deployment-engine/boot-1".into(),
        pod_uid: None,
        process_boot_id: "boot-1".into(),
        engine_version: "1.0.0".into(),
        contract_digest: ENGINE_CONTRACT_DIGEST.into(),
        capabilities: [ACTIVE_ACTIVE_ENGINE_CAPABILITY.into()]
            .into_iter()
            .collect(),
        claim_capacity: 4,
        registration_nonce: "deployment-registration-1".into(),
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
    let second_membership = PostgresMembership::new(second_host.clone(), membership_config)
        .expect("second host membership config");
    let second_registration = EngineRegistration {
        cluster_id: "deployment-cluster".into(),
        instance_id: "deployment-engine/boot-2".into(),
        pod_uid: None,
        process_boot_id: "boot-2".into(),
        engine_version: "1.0.0".into(),
        contract_digest: ENGINE_CONTRACT_DIGEST.into(),
        capabilities: [ACTIVE_ACTIVE_ENGINE_CAPABILITY.into()]
            .into_iter()
            .collect(),
        claim_capacity: 4,
        registration_nonce: "deployment-registration-2".into(),
    };
    let second_starting = second_membership
        .register(&context, second_registration.clone())
        .await
        .expect("register second engine host");
    let second_active = second_membership
        .activate(
            &context,
            EngineActivation {
                instance_id: second_registration.instance_id.clone(),
                epoch: second_starting.epoch,
                expected_revision: second_starting.revision,
            },
        )
        .await
        .expect("activate second engine host");
    let identity = DeploymentMutationIdentity {
        engine_instance_id: registration.instance_id.clone(),
        engine_epoch: active.epoch,
    };
    let second_identity = DeploymentMutationIdentity {
        engine_instance_id: second_registration.instance_id.clone(),
        engine_epoch: second_active.epoch,
    };
    let deployment = DeploymentId::new(scope.clone(), "default").expect("deployment id");
    let now = Utc::now();
    let build = DeploymentBuild {
        deployment: deployment.clone(),
        build_id: "orders-build-a".into(),
        contract_digest: format!("sha256:{}", "a".repeat(64)),
        capabilities: Default::default(),
        workflows: vec![SupportedWorkflow {
            workflow_id: "orders".into(),
            version: "1.0.0".into(),
            manifest_digest: format!("sha256:{}", "b".repeat(64)),
        }],
        protocol_range: VersionRange::new(Version::new(1, 0, 0), Version::new(2, 0, 0)),
        state: BuildState::Registered,
        revision: 1,
        connected_workers: 0,
        created_at: now,
        updated_at: now,
    };
    let mut descriptor: WorkerDescriptor = serde_json::from_value(json!({
        "workerId": "orders-worker-a",
        "generation": 1,
        "buildId": build.build_id,
        "availableSlots": 1,
        "engineInstanceId": registration.instance_id,
        "engineEpoch": active.epoch,
        "lastObservedAt": now,
        "state": "active"
    }))
    .expect("worker descriptor");
    descriptor.capabilities = build.capabilities.clone();
    descriptor.protocol_range = build.protocol_range;
    let placement = PostgresPlacement::new(first_host.clone()).expect("selected schema module");
    placement
        .register(&context, descriptor.clone())
        .await
        .expect("register worker placement");
    let first_registry =
        PostgresDeploymentRegistry::new(first_host.clone()).expect("selected schema module");
    let second_registry =
        PostgresDeploymentRegistry::new(second_host.clone()).expect("selected schema module");

    // Act
    let registered = first_registry
        .register_worker_build(
            &context,
            build.clone(),
            "orders-worker-a",
            "orders-session-a",
            &identity,
        )
        .await
        .expect("register worker build");
    let capability_mismatch_worker = WorkerDescriptor {
        worker_id: "orders-worker-capability-mismatch".into(),
        capabilities: [Capability::new("other-capability").expect("capability")]
            .into_iter()
            .collect(),
        ..descriptor.clone()
    };
    placement
        .register(&context, capability_mismatch_worker)
        .await
        .expect("register worker with changed capabilities");
    let capability_mismatch = first_registry
        .register_worker_build(
            &context,
            build.clone(),
            "orders-worker-capability-mismatch",
            "orders-session-capability-mismatch",
            &identity,
        )
        .await;
    let protocol_mismatch_worker = WorkerDescriptor {
        worker_id: "orders-worker-protocol-mismatch".into(),
        protocol_range: VersionRange::new(Version::new(2, 0, 0), Version::new(3, 0, 0)),
        ..descriptor.clone()
    };
    placement
        .register(&context, protocol_mismatch_worker)
        .await
        .expect("register worker with changed protocol range");
    let protocol_mismatch = first_registry
        .register_worker_build(
            &context,
            build.clone(),
            "orders-worker-protocol-mismatch",
            "orders-session-protocol-mismatch",
            &identity,
        )
        .await;
    let manifest_mismatch_worker = WorkerDescriptor {
        worker_id: "orders-worker-manifest-mismatch".into(),
        ..descriptor.clone()
    };
    placement
        .register(&context, manifest_mismatch_worker)
        .await
        .expect("register worker with changed workflow manifest");
    let manifest_mismatch_build = DeploymentBuild {
        workflows: vec![SupportedWorkflow {
            workflow_id: "orders".into(),
            version: "2.0.0".into(),
            manifest_digest: format!("sha256:{}", "d".repeat(64)),
        }],
        ..build.clone()
    };
    let manifest_mismatch = first_registry
        .register_worker_build(
            &context,
            manifest_mismatch_build,
            "orders-worker-manifest-mismatch",
            "orders-session-manifest-mismatch",
            &identity,
        )
        .await;
    let second_worker = WorkerDescriptor {
        worker_id: "orders-worker-b".into(),
        build_id: "orders-build-b".into(),
        ..descriptor
    };
    placement
        .register(&context, second_worker)
        .await
        .expect("register second worker placement");
    let second_build = DeploymentBuild {
        build_id: "orders-build-b".into(),
        contract_digest: format!("sha256:{}", "c".repeat(64)),
        ..build.clone()
    };
    let worker_limited_registry = PostgresDeploymentRegistry::with_limits(
        first_host.clone(),
        DeploymentRegistryLimits {
            max_active_builds_per_deployment: 16,
            max_observable_workers_per_host: 1,
        },
    )
    .expect("worker limits");
    let worker_limit = worker_limited_registry
        .register_worker_build(
            &context,
            second_build.clone(),
            "orders-worker-b",
            "orders-session-b",
            &identity,
        )
        .await;
    let build_limited_registry = PostgresDeploymentRegistry::with_limits(
        first_host.clone(),
        DeploymentRegistryLimits {
            max_active_builds_per_deployment: 1,
            max_observable_workers_per_host: 10,
        },
    )
    .expect("build limits");
    let build_limit = build_limited_registry
        .register_worker_build(
            &context,
            second_build.clone(),
            "orders-worker-b",
            "orders-session-b",
            &identity,
        )
        .await;
    let registered_second_build = first_registry
        .register_worker_build(
            &context,
            second_build,
            "orders-worker-b",
            "orders-session-b",
            &identity,
        )
        .await
        .expect("register replacement worker build");
    let builds_from_second_host = second_registry
        .list_builds(&context, &scope, 10)
        .await
        .expect("read shared builds from second host");
    let first_deployment_page = first_registry
        .list_builds_page(
            &context,
            &DeploymentBuildPageRequest {
                scope: scope.clone(),
                page_size: 1,
                page_token: None,
            },
        )
        .await
        .expect("read first deployment page");
    let second_deployment_page = first_registry
        .list_builds_page(
            &context,
            &DeploymentBuildPageRequest {
                scope: scope.clone(),
                page_size: 1,
                page_token: first_deployment_page.next_page_token.clone(),
            },
        )
        .await
        .expect("read second deployment page");
    let mut replacement_descriptor = placement
        .descriptor(&context, "orders-worker-a")
        .await
        .expect("read original worker placement")
        .expect("original worker placement exists");
    replacement_descriptor.worker_id = "orders-worker-a-replacement".into();
    replacement_descriptor.generation = replacement_descriptor.generation.saturating_add(1);
    replacement_descriptor.engine_instance_id = Some(second_registration.instance_id.clone());
    replacement_descriptor.engine_epoch = Some(second_active.epoch);
    placement
        .register(&context, replacement_descriptor)
        .await
        .expect("register exact-build replacement placement");
    let replacement_build = second_registry
        .register_worker_build(
            &context,
            build.clone(),
            "orders-worker-a-replacement",
            "orders-session-a-replacement",
            &second_identity,
        )
        .await
        .expect("register exact-build replacement worker on the second Host");
    let request = SetRolloutPolicyRequest {
        scope: scope.clone(),
        workflow_id: "orders".into(),
        expected_revision: 0,
        command_id: "orders-rollout-1".into(),
        policy: RolloutPolicy::Pinned {
            build_id: build.build_id.clone(),
        },
    };
    let policy = first_registry
        .set_rollout_policy(&context, &request, &identity)
        .await
        .expect("set rollout policy");
    let repeated_policy = second_registry
        .set_rollout_policy(&context, &request, &identity)
        .await
        .expect("replay rollout policy receipt");
    let selection = second_registry
        .select_build(&context, &scope, "orders", "execution-1")
        .await
        .expect("select build on second host");
    let original_decision = selection.as_ref().expect("select original build").clone();
    let long_execution =
        ExecutionRef::new("orders-long-running-a", "run-0").expect("long execution reference");
    let long_execution_context = execution_node_context(&scope, &long_execution);
    let mut long_execution_view = execution_view(&long_execution.clone(), scope.clone());
    long_execution_view.pins.deployment = Some(original_decision.clone());
    long_execution_view
        .state
        .insert("checkpoint".into(), json!("orders-build-a"));
    long_execution_view
        .state
        .insert("result".into(), json!({"acceptedBy": "orders-build-a"}));
    let long_execution_digest = long_execution_view.definition_hash.clone();
    first_host
        .start(
            &long_execution_context,
            StartRequest::new(long_execution_view, Vec::new()),
        )
        .await
        .expect("start long execution pinned to build A");
    let percent_policy = RolloutPolicy::Percent {
        builds: vec![
            RolloutBuildWeight {
                build_id: "orders-build-a".into(),
                basis_points: 5_000,
            },
            RolloutBuildWeight {
                build_id: "orders-build-b".into(),
                basis_points: 5_000,
            },
        ],
    };
    let percent_request = SetRolloutPolicyRequest {
        scope: scope.clone(),
        workflow_id: "orders".into(),
        expected_revision: policy.revision,
        command_id: "orders-rollout-percent".into(),
        policy: percent_policy.clone(),
    };
    let percent_rollout = first_registry
        .set_rollout_policy(&context, &percent_request, &identity)
        .await
        .expect("ramp new starts across builds A and B");
    let policy_id = RolloutDecision::policy_id(&scope, "orders");
    let key_for_build = |build_id: &str| {
        (0..10_000)
            .map(|index| format!("orders-start-{index}"))
            .find(|key| {
                let bucket = RolloutDecision::stable_bucket(&policy_id, key);
                percent_policy.select(bucket).expect("select percent build") == build_id
            })
            .expect("percentage policy has a key for each build")
    };
    let key_for_a = key_for_build("orders-build-a");
    let key_for_b = key_for_build("orders-build-b");
    let percent_selection_a = second_registry
        .select_build(&context, &scope, "orders", &key_for_a)
        .await
        .expect("select build A from rollout percentage");
    let percent_selection_b = second_registry
        .select_build(&context, &scope, "orders", &key_for_b)
        .await
        .expect("select build B from rollout percentage");
    let rollback_request = SetRolloutPolicyRequest {
        scope: scope.clone(),
        workflow_id: "orders".into(),
        expected_revision: percent_rollout.revision,
        command_id: "orders-rollout-rollback-a".into(),
        policy: RolloutPolicy::Pinned {
            build_id: "orders-build-a".into(),
        },
    };
    let rollback = first_registry
        .set_rollout_policy(&context, &rollback_request, &identity)
        .await
        .expect("roll back new starts to build A");
    let selection_after_rollback = second_registry
        .select_build(&context, &scope, "orders", &key_for_b)
        .await
        .expect("select the rolled-back policy for a new start");
    let reopened_long_execution = second_host
        .load(&long_execution_context, &long_execution)
        .await
        .expect("load long execution from the restarted Host")
        .expect("long execution remains persisted");
    placement
        .set_draining(&context, "orders-worker-a", true)
        .await
        .expect("worker becomes unavailable");
    let selection_without_ready_workers = second_registry
        .select_build(&context, &scope, "orders", "execution-2")
        .await
        .expect("keep the selected build pinned while its worker is unavailable");
    let visible_workers = placement
        .workers(&context)
        .await
        .expect("observe worker health and capacity without journal writes");
    let visible_engines = second_membership
        .list(
            &context,
            EngineMembershipQuery {
                cluster_id: Some("deployment-cluster".into()),
                states: [EngineMembershipState::Active].into_iter().collect(),
                limit: 10,
            },
        )
        .await
        .expect("observe active Host membership without journal writes");
    let journal_view_before_health_read = second_host
        .load(&long_execution_context, &long_execution)
        .await
        .expect("read pinned journal before health snapshot")
        .expect("pinned execution remains available");
    let journal_view_after_health_read = second_host
        .load(&long_execution_context, &long_execution)
        .await
        .expect("read pinned journal after health snapshot")
        .expect("pinned execution remains available after health snapshot");
    let stale_identity = DeploymentMutationIdentity {
        engine_instance_id: "deployment-engine/stale".into(),
        engine_epoch: active.epoch,
    };
    let unauthorized_mutation = second_registry
        .set_rollout_policy(
            &context,
            &SetRolloutPolicyRequest {
                command_id: "orders-rollout-unauthorized".into(),
                ..request.clone()
            },
            &stale_identity,
        )
        .await;
    let changed_build = DeploymentBuild {
        contract_digest: format!("sha256:{}", "c".repeat(64)),
        ..build
    };
    let identity_change = first_registry
        .register_worker_build(
            &context,
            changed_build,
            "orders-worker-a",
            "orders-session-a",
            &identity,
        )
        .await;
    let stale_revision = first_registry
        .set_rollout_policy(
            &context,
            &SetRolloutPolicyRequest {
                command_id: "orders-rollout-stale-revision".into(),
                ..request
            },
            &identity,
        )
        .await;
    let invalid_retirement = first_registry
        .set_build_state(
            &context,
            &SetBuildStateRequest {
                deployment: deployment.clone(),
                build_id: "orders-build-a".into(),
                state: BuildState::Retired,
                expected_revision: registered.revision,
                command_id: "orders-build-invalid-retire".into(),
            },
            &identity,
        )
        .await;
    let nonexistent_build = first_registry
        .set_build_state(
            &context,
            &SetBuildStateRequest {
                deployment: deployment.clone(),
                build_id: "orders-build-missing".into(),
                state: BuildState::Draining,
                expected_revision: 0,
                command_id: "orders-build-missing".into(),
            },
            &identity,
        )
        .await;
    let activation_store =
        PostgresDurableActivationStore::new(first_host.clone()).expect("selected schema module");
    let second_activation_store =
        PostgresDurableActivationStore::new(second_host.clone()).expect("selected schema module");
    let assigned_activation_id = "orders-pinned-activation-assigned";
    let assigned_intent = ActivationIntent {
        worker_id: None,
        deployment_pin: Some(original_decision.clone()),
        ..activation_intent(assigned_activation_id)
    };
    activation_store
        .enqueue(assigned_intent)
        .await
        .expect("persist pinned activation intent");
    let assigned_claim = activation_store
        .claim_batch(DurableActivationClaimRequest {
            worker_id: "orders-worker-a".into(),
            worker_instance_id: "orders-instance-a".into(),
            session_id: "orders-session-a".into(),
            engine_instance_id: registration.instance_id.clone(),
            engine_epoch: active.epoch,
            activation_id: Some(assigned_activation_id.into()),
            queue: "default".into(),
            available_slots: 1,
            lease_duration_ms: 60_000,
        })
        .await
        .expect("claim pinned work on its ready build");
    let draining_request = SetBuildStateRequest {
        deployment: deployment.clone(),
        build_id: "orders-build-a".into(),
        state: BuildState::Draining,
        expected_revision: registered.revision,
        command_id: "orders-build-drain".into(),
    };
    let draining_build = first_registry
        .set_build_state(&context, &draining_request, &identity)
        .await
        .expect("drain build");
    let candidates_without_build_a = placement
        .candidates(&context, &WorkerSelector::default())
        .await
        .expect("observe compatible workers after build A starts draining");
    let live_lease_claim_while_draining = second_activation_store
        .claim_batch(DurableActivationClaimRequest {
            worker_id: "orders-worker-a-replacement".into(),
            worker_instance_id: "orders-instance-a-replacement".into(),
            session_id: "orders-session-a-replacement".into(),
            engine_instance_id: second_registration.instance_id.clone(),
            engine_epoch: second_active.epoch,
            activation_id: Some(assigned_activation_id.into()),
            queue: "default".into(),
            available_slots: 1,
            lease_duration_ms: 60_000,
        })
        .await
        .expect("live assigned lease stays owned while its build drains");
    let expired_at = Utc::now() - ChronoDuration::seconds(1);
    sqlx::query(
        "UPDATE flektor_durable_activations
         SET lease_expires_at = $2,
             record_json = jsonb_set(record_json, '{leaseExpiresAt}', to_jsonb($3::TEXT), true)
         WHERE activation_id = $1",
    )
    .bind(assigned_activation_id)
    .bind(expired_at)
    .bind(expired_at.to_rfc3339())
    .execute(first_host.pool())
    .await
    .expect("expire the original assigned lease");
    let new_during_drain_id = "orders-pinned-activation-new-during-drain";
    activation_store
        .enqueue(ActivationIntent {
            worker_id: None,
            deployment_pin: Some(original_decision.clone()),
            ..activation_intent(new_during_drain_id)
        })
        .await
        .expect("persist a new activation pinned to the draining build");
    let new_during_drain_claim = second_activation_store
        .claim_batch(DurableActivationClaimRequest {
            worker_id: "orders-worker-a-replacement".into(),
            worker_instance_id: "orders-instance-a-replacement".into(),
            session_id: "orders-session-a-replacement".into(),
            engine_instance_id: second_registration.instance_id.clone(),
            engine_epoch: second_active.epoch,
            activation_id: Some(new_during_drain_id.into()),
            queue: "default".into(),
            available_slots: 1,
            lease_duration_ms: 60_000,
        })
        .await
        .expect("check that draining rejects a new pinned activation");
    let reclaimed_claim = second_activation_store
        .claim_batch(DurableActivationClaimRequest {
            worker_id: "orders-worker-a-replacement".into(),
            worker_instance_id: "orders-instance-a-replacement".into(),
            session_id: "orders-session-a-replacement".into(),
            engine_instance_id: second_registration.instance_id.clone(),
            engine_epoch: second_active.epoch,
            activation_id: Some(assigned_activation_id.into()),
            queue: "default".into(),
            available_slots: 1,
            lease_duration_ms: 60_000,
        })
        .await
        .expect("second Host reclaims assigned work on an exact build while draining");
    let original_lease = &assigned_claim[0].record;
    let stale_worker_completion = activation_store
        .complete(ActivationCompletion {
            activation_id: assigned_activation_id.into(),
            session_id: "orders-session-a".into(),
            lease_token: original_lease
                .lease_token
                .clone()
                .expect("original assigned lease token"),
            fence: original_lease.fence,
            outcome: ActivationOutcome::Succeeded(b"stale worker result".to_vec()),
        })
        .await;
    let replacement_lease = &reclaimed_claim[0].record;
    second_activation_store
        .complete(ActivationCompletion {
            activation_id: assigned_activation_id.into(),
            session_id: "orders-session-a-replacement".into(),
            lease_token: replacement_lease
                .lease_token
                .clone()
                .expect("replacement lease token"),
            fence: replacement_lease.fence,
            outcome: ActivationOutcome::Succeeded(b"replacement worker result".to_vec()),
        })
        .await
        .expect("replacement worker completes the reclaimed activation");
    sqlx::query("DELETE FROM flektor_durable_activations WHERE activation_id = ANY($1)")
        .bind(vec![assigned_activation_id, new_during_drain_id])
        .execute(first_host.pool())
        .await
        .expect("remove activation records after conformance claims");
    let draining_replay = second_registry
        .set_build_state(&context, &draining_request, &identity)
        .await
        .expect("replay build state receipt");
    let draining_selection = second_registry
        .select_build(&context, &scope, "orders", "execution-draining")
        .await;
    let draining_policy = first_registry
        .set_rollout_policy(
            &context,
            &SetRolloutPolicyRequest {
                scope: scope.clone(),
                workflow_id: "orders".into(),
                expected_revision: rollback.revision,
                command_id: "orders-rollout-draining".into(),
                policy: RolloutPolicy::Pinned {
                    build_id: "orders-build-a".into(),
                },
            },
            &identity,
        )
        .await;
    let policy_after_drain = first_registry
        .set_rollout_policy(
            &context,
            &SetRolloutPolicyRequest {
                scope: scope.clone(),
                workflow_id: "orders".into(),
                expected_revision: rollback.revision,
                command_id: "orders-rollout-to-b".into(),
                policy: RolloutPolicy::Pinned {
                    build_id: "orders-build-b".into(),
                },
            },
            &identity,
        )
        .await
        .expect("send new starts to the ready replacement build");
    let activation_expires_at = Utc::now() + ChronoDuration::minutes(5);
    sqlx::query(
        "INSERT INTO flektor_durable_activations (
            activation_id, idempotency_key, intent_digest, queue, state, fence,
            delivery_attempt, session_id, lease_token, lease_expires_at, updated_at, record_json
         ) VALUES ($1, $1, $2, $3, 'leased', 1, 1, $4, $5, $6, $7, $8)",
    )
    .bind("orders-build-a-active-lease")
    .bind("digest")
    .bind("orders")
    .bind("orders-session-a")
    .bind("lease-token")
    .bind(activation_expires_at)
    .bind(Utc::now())
    .bind(Json(json!({"workerId": "orders-worker-a"})))
    .execute(first_host.pool())
    .await
    .expect("insert active build lease");
    let retire_request = SetBuildStateRequest {
        deployment: deployment.clone(),
        build_id: "orders-build-a".into(),
        state: BuildState::Retired,
        expected_revision: draining_build.revision,
        command_id: "orders-build-retire".into(),
    };
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         SELECT 'orders-short-circuited', run_id, organization_id, project_id, environment,
                workflow_id, 'short_circuited', revision,
                jsonb_set(view_json, '{status}', to_jsonb('short_circuited'::TEXT)),
                definition_json, updated_at
         FROM flektor_executions WHERE execution_id = $1 AND run_id = 'run-0'",
    )
    .bind(long_execution.execution_id.as_str())
    .execute(first_host.pool())
    .await
    .expect("insert a finished execution pinned to the same build");
    let blocked_retirement = first_registry
        .set_build_state(&context, &retire_request, &identity)
        .await;
    sqlx::query("DELETE FROM flektor_durable_activations WHERE activation_id = $1")
        .bind("orders-build-a-active-lease")
        .execute(first_host.pool())
        .await
        .expect("delete active build lease");
    sqlx::query(
        "UPDATE flektor_executions
         SET status = 'succeeded', revision = revision + 1,
             view_json = jsonb_set(view_json, '{status}', to_jsonb('succeeded'::TEXT)),
             updated_at = clock_timestamp()
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(long_execution.execution_id.as_str())
    .bind("run-0")
    .execute(first_host.pool())
    .await
    .expect("complete the pinned long execution");
    let retired_build = first_registry
        .set_build_state(&context, &retire_request, &identity)
        .await
        .expect("retire build after active work is gone");
    let retirement_replay = second_registry
        .set_build_state(&context, &retire_request, &identity)
        .await
        .expect("replay retirement receipt from second host");
    let rollback_to_retired = first_registry
        .set_rollout_policy(
            &context,
            &SetRolloutPolicyRequest {
                scope: scope.clone(),
                workflow_id: "orders".into(),
                expected_revision: policy_after_drain.revision,
                command_id: "orders-rollout-retired-a".into(),
                policy: RolloutPolicy::Pinned {
                    build_id: "orders-build-a".into(),
                },
            },
            &identity,
        )
        .await;

    // Assert
    assert_eq!(registered.state, BuildState::Ready);
    assert_eq!(registered.connected_workers, 1);
    assert_eq!(replacement_build.state, BuildState::Ready);
    assert!(matches!(
        worker_limit,
        Err(CoreError::DeploymentLimitExceeded)
    ));
    assert!(matches!(
        build_limit,
        Err(CoreError::DeploymentLimitExceeded)
    ));
    assert_eq!(
        builds_from_second_host,
        vec![registered.clone(), registered_second_build.clone()]
    );
    assert_eq!(first_deployment_page.builds.len(), 1);
    assert!(first_deployment_page.next_page_token.is_some());
    assert_eq!(second_deployment_page.builds.len(), 1);
    assert!(second_deployment_page.next_page_token.is_none());
    assert_ne!(
        first_deployment_page.builds[0].build_id,
        second_deployment_page.builds[0].build_id
    );
    assert_eq!(policy, repeated_policy);
    assert_eq!(
        selection.expect("policy selects a build").build_id,
        "orders-build-a"
    );
    assert_eq!(
        percent_selection_a
            .expect("percentage selects build A")
            .build_id,
        "orders-build-a"
    );
    assert_eq!(
        percent_selection_b
            .expect("percentage selects build B")
            .build_id,
        "orders-build-b"
    );
    assert_eq!(
        rollback.policy,
        RolloutPolicy::Pinned {
            build_id: "orders-build-a".into()
        }
    );
    assert_eq!(
        selection_after_rollback
            .expect("rollback policy selects build A for new starts")
            .build_id,
        "orders-build-a"
    );
    assert_eq!(
        reopened_long_execution.pins.deployment,
        Some(original_decision)
    );
    assert_eq!(
        reopened_long_execution.definition_hash,
        long_execution_digest
    );
    assert_eq!(
        reopened_long_execution.state.get("checkpoint"),
        Some(&json!("orders-build-a"))
    );
    assert_eq!(
        reopened_long_execution.state.get("result"),
        Some(&json!({"acceptedBy": "orders-build-a"}))
    );
    assert!(
        visible_workers
            .iter()
            .any(|worker| worker.worker_id == "orders-worker-a-replacement")
    );
    assert_eq!(visible_engines.len(), 2);
    assert!(
        !candidates_without_build_a
            .iter()
            .any(|worker| worker.worker_id == "orders-worker-a-replacement"),
        "registered worker for draining build A remained a placement candidate: {candidates_without_build_a:?}; receipt: {draining_build:?}"
    );
    assert_eq!(
        journal_view_before_health_read.revision,
        journal_view_after_health_read.revision
    );
    assert_eq!(
        journal_view_before_health_read.pins,
        journal_view_after_health_read.pins
    );
    assert_eq!(
        journal_view_before_health_read.definition_hash,
        journal_view_after_health_read.definition_hash
    );
    assert_eq!(
        selection_without_ready_workers
            .expect("unavailable policy target remains selected")
            .build_id,
        "orders-build-a"
    );
    assert!(matches!(
        unauthorized_mutation,
        Err(CoreError::InvalidFencing)
    ));
    assert!(matches!(
        identity_change,
        Err(CoreError::DeploymentBuildConflict)
    ));
    assert!(matches!(
        capability_mismatch,
        Err(CoreError::DeploymentBuildConflict)
    ));
    assert!(matches!(
        protocol_mismatch,
        Err(CoreError::DeploymentBuildConflict)
    ));
    assert!(matches!(
        manifest_mismatch,
        Err(CoreError::DeploymentBuildConflict)
    ));
    assert!(matches!(
        stale_revision,
        Err(CoreError::DeploymentRevisionConflict { .. })
    ));
    let premature_retirement_error = invalid_retirement
        .as_ref()
        .expect_err("retirement is blocked while leases and pins exist");
    assert_eq!(
        ErrorCode::from(premature_retirement_error).as_str(),
        rejections["prematureRetirement"]["errorCode"]
            .as_str()
            .expect("premature-retirement fixture code")
    );
    assert!(matches!(
        premature_retirement_error,
        CoreError::BuildInUse {
            active_leases: 0,
            active_executions: 1,
        }
    ));
    let nonexistent_build_error = nonexistent_build
        .as_ref()
        .expect_err("unknown build rejected");
    assert_eq!(
        ErrorCode::from(nonexistent_build_error).as_str(),
        rejections["nonexistentBuild"]["errorCode"]
            .as_str()
            .expect("unknown-build fixture code")
    );
    assert!(matches!(
        nonexistent_build_error,
        CoreError::BuildNotRegistered
    ));
    assert_eq!(draining_build.state, BuildState::Draining);
    assert_eq!(assigned_claim.len(), 1);
    assert_eq!(assigned_claim[0].record.delivery_attempt, 1);
    assert!(live_lease_claim_while_draining.is_empty());
    assert!(new_during_drain_claim.is_empty());
    assert_eq!(reclaimed_claim.len(), 1);
    assert_eq!(reclaimed_claim[0].record.delivery_attempt, 2);
    assert!(matches!(
        stale_worker_completion,
        Err(DurableActivationError::StaleSession { .. })
            | Err(DurableActivationError::StaleFence { .. })
    ));
    assert_eq!(draining_build, draining_replay);
    assert!(matches!(
        draining_selection,
        Err(CoreError::NoCompatibleBuild)
    ));
    let draining_policy_error = draining_policy
        .as_ref()
        .expect_err("draining build cannot enter rollout policy");
    assert_eq!(
        ErrorCode::from(draining_policy_error).as_str(),
        rejections["policyWithDrainingBuild"]["errorCode"]
            .as_str()
            .expect("draining-policy fixture code")
    );
    assert!(matches!(
        draining_policy_error,
        CoreError::RolloutPolicyInvalid
    ));
    let rollback_to_retired_error = rollback_to_retired
        .as_ref()
        .expect_err("retired build cannot be a rollback target");
    assert_eq!(
        ErrorCode::from(rollback_to_retired_error).as_str(),
        rejections["rollbackToRetiredBuild"]["errorCode"]
            .as_str()
            .expect("retired-rollback fixture code")
    );
    assert!(matches!(
        rollback_to_retired_error,
        CoreError::RolloutPolicyInvalid
    ));
    let blocked_retirement_error = blocked_retirement
        .as_ref()
        .expect_err("active lease and execution pin block retirement");
    assert_eq!(
        ErrorCode::from(blocked_retirement_error).as_str(),
        rejections["prematureRetirement"]["errorCode"]
            .as_str()
            .expect("premature-retirement fixture code")
    );
    assert!(matches!(
        blocked_retirement_error,
        CoreError::BuildInUse {
            active_leases: 1,
            active_executions: 1
        }
    ));
    assert_eq!(retired_build.state, BuildState::Retired);
    assert_eq!(retired_build, retirement_replay);
}

async fn lock_with_a_stale_fence_token_cannot_commit(store: &PostgresStorage) {
    // Arrange
    let scope = ProductScope::new("lock-fence-org", "postgres", "integration").expect("scope");
    let execution = ExecutionRef::new("lock-fence-commit", "run-0").expect("execution");
    let execution_context = execution_node_context(&scope, &execution);
    store
        .start(
            &execution_context,
            StartRequest::new(execution_view(&execution, scope), Vec::new()),
        )
        .await
        .expect("start lock-fence execution");
    let locks = PostgresLockPort::new(store.clone()).expect("selected schema module");
    let lock_request = || LockAcquireRequest {
        execution: execution.clone(),
        invocation_id: "invocation-a".into(),
        node: NodeDefinition::default(),
        lock_key: "resource-a".into(),
        owner_token: "owner-a".into(),
        ttl: Some(TimeDuration::from_secs(30)),
        wait: None,
        expected_revision: None,
    };
    let first = locks
        .acquire_or_wait(&execution_context, lock_request())
        .await
        .expect("acquire first resource fence");
    let stale_fence = match first {
        LockAcquireResult::Acquired { fencing_token, .. } => fencing_token,
        LockAcquireResult::Waiting { .. } => panic!("first lock acquisition must win"),
    };
    locks
        .release(&execution_context, "resource-a", "owner-a", &stale_fence)
        .await
        .expect("release first resource fence");
    let second = locks
        .acquire_or_wait(&execution_context, lock_request())
        .await
        .expect("acquire replacement resource fence");
    let current_fence = match second {
        LockAcquireResult::Acquired { fencing_token, .. } => fencing_token,
        LockAcquireResult::Waiting { .. } => panic!("released lock must be available"),
    };
    let before = store
        .load(&execution_context, &execution)
        .await
        .expect("load execution")
        .expect("started execution");
    let mut after = before.clone();
    after.revision += 1;
    after.status = WorkflowStatus::Paused;
    after.metadata.now = Some(Utc::now());

    // Act
    let mut stale_delta = TransitionDelta::from_transition(
        &before,
        &after,
        "stale-lock-fence-commit",
        execution.clone(),
        Some("invocation-a".into()),
        None,
        None,
    )
    .expect("build stale-fence transition");
    stale_delta.lock_fences.push(ResourceLockFence {
        lock_key: "resource-a".into(),
        fencing_token: stale_fence,
    });
    let stale_commit = store
        .commit_delta(&execution_context, stale_delta, Effects::default())
        .await;
    let unchanged = store
        .load(&execution_context, &execution)
        .await
        .expect("reload execution after stale fence");
    let mut current_delta = TransitionDelta::from_transition(
        &before,
        &after,
        "current-lock-fence-commit",
        execution.clone(),
        Some("invocation-a".into()),
        None,
        None,
    )
    .expect("build current-fence transition");
    current_delta.lock_fences.push(ResourceLockFence {
        lock_key: "resource-a".into(),
        fencing_token: current_fence,
    });
    let current_commit = store
        .commit_delta(&execution_context, current_delta, Effects::default())
        .await;

    // Assert
    assert!(matches!(stale_commit, Err(CoreError::InvalidFencing)));
    assert_eq!(
        unchanged
            .expect("execution remains committed before retry")
            .revision,
        before.revision
    );
    assert!(current_commit.is_ok());
}

async fn stale_node_claim_without_membership_cannot_commit(store: &PostgresStorage) {
    let scope = ProductScope::new("claim-fence-org", "postgres", "integration").expect("scope");
    let execution = ExecutionRef::new("claim-fence-no-membership", "run-0").expect("execution");
    let context = execution_node_context(&scope, &execution);
    store
        .start(
            &context,
            StartRequest::new(execution_view(&execution, scope), Vec::new()),
        )
        .await
        .expect("start claim-fence execution");
    let before = store
        .load(&context, &execution)
        .await
        .expect("load execution")
        .expect("started execution");
    let claim_request = |owner: &str| NodeClaimRequest {
        execution: execution.clone(),
        node: "node-a".into(),
        invocation_id: "invocation-a".into(),
        generation: 1,
        owner_id: owner.into(),
        engine_instance_id: None,
        engine_epoch: None,
        fencing_token: None,
        now: Utc::now(),
        lease_duration: TimeDuration::from_secs(30),
    };
    let old_claim = store
        .claim(&context, claim_request("host-a"))
        .await
        .expect("claim for first host")
        .expect("first host owns the claim");
    sqlx::query(
        "UPDATE flektor_node_claims SET expires_at = clock_timestamp() - interval '1 second'
         WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&old_claim.invocation_id)
    .execute(store.pool())
    .await
    .expect("expire first host claim");
    let new_claim = store
        .claim(&context, claim_request("host-b"))
        .await
        .expect("claim for replacement host")
        .expect("replacement host owns the claim");
    let mut after = before.clone();
    after.revision += 1;
    after.status = WorkflowStatus::Paused;
    after.metadata.now = Some(Utc::now());
    let mut stale_delta = TransitionDelta::from_transition(
        &before,
        &after,
        "stale-no-membership-transition",
        execution.clone(),
        Some(old_claim.invocation_id.clone()),
        Some(FencingToken(old_claim.fencing_token.0)),
        None,
    )
    .expect("build stale transition");
    stale_delta.claim_owner_id = Some("host-a".into());
    let stale_commit = store
        .commit_delta(&context, stale_delta, Effects::default())
        .await;

    let mut current_delta = TransitionDelta::from_transition(
        &before,
        &after,
        "current-no-membership-transition",
        execution,
        Some(new_claim.invocation_id.clone()),
        Some(FencingToken(new_claim.fencing_token.0)),
        None,
    )
    .expect("build current transition");
    current_delta.claim_owner_id = Some("host-b".into());
    let current_commit = store
        .commit_delta(&context, current_delta, Effects::default())
        .await;

    assert!(matches!(stale_commit, Err(CoreError::InvalidFencing)));
    assert!(current_commit.is_ok());
}

async fn a_waiting_stream_parent_can_be_claimed_only_while_its_run_is_live(
    store: &PostgresStorage,
) {
    // Arrange
    let scope = ProductScope::new("stream-claim-org", "postgres", "integration").expect("scope");
    let phases = [
        ("active", StreamRunPhase::Active),
        ("completed", StreamRunPhase::Completed),
    ];
    let mut claimed = Vec::new();

    // Act
    for (name, phase) in phases {
        let execution =
            ExecutionRef::new(format!("stream-claim-{name}"), "run-0").expect("execution");
        let context = execution_node_context(&scope, &execution);
        let mut view = execution_view(&execution, scope.clone());
        view.control.stream_runs.insert(
            "stream-control".into(),
            StreamRunState {
                control_id: "stream-control".into(),
                parent_node: "stream".into(),
                phase,
                ..StreamRunState::default()
            },
        );
        store
            .start(&context, StartRequest::new(view, Vec::new()))
            .await
            .expect("start stream execution");
        let request = NodeClaimRequest {
            node: "stream".into(),
            invocation_id: "stream-window-job".into(),
            engine_instance_id: None,
            engine_epoch: None,
            ..claim_request(&execution, "stream-host")
        };
        let claim = store
            .claim(&context, request)
            .await
            .expect("claim stream job");
        claimed.push(claim.is_some());
    }

    // Assert
    assert_eq!(claimed, [true, false]);
}

async fn run_postgres_conformance() {
    let docker_available = ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP postgres conformance: Docker is unavailable");
        return;
    }
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL test container");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresModuleSet::all())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");

    // Arrange
    let store = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("connect first host");
    let migrator =
        PostgresMigrator::new(store.pool().clone()).with_modules(PostgresModuleSet::all());
    let readiness_resource = store.readiness_resource();
    assert!(readiness_resource.health().await.is_err());
    let migration = migrator.migrate().await.expect("apply schema migrations");
    let ready = store.verify_ready().await.expect("verify host readiness");
    assert!(
        migration
            .current
            .iter()
            .all(|version| migration.applied.contains(version))
    );
    assert_eq!(ready.installed, migration.current);
    assert_eq!(ready.installed.len(), PostgresModule::ALL.len());
    assert!(ready.checksums_valid && ready.privileges_valid);
    readiness_resource
        .health()
        .await
        .expect("registered PostgreSQL resource passes Host readiness");

    let scope = ProductScope::new("test-org", "postgres", "integration").expect("scope");
    let workflow_call_scope =
        ProductScope::new("workflow-call-org", "postgres-workflow-call", "integration")
            .expect("workflow-call scope");
    workflow_call_parent_links_are_durable_and_closed_parents_reject_new_children(
        &store,
        &workflow_call_scope,
    )
    .await;
    commit_requires_a_current_membership_epoch(&store).await;
    lock_with_a_stale_fence_token_cannot_commit(&store).await;
    stale_node_claim_without_membership_cannot_commit(&store).await;
    a_waiting_stream_parent_can_be_claimed_only_while_its_run_is_live(&store).await;
    let execution = ExecutionRef::new("postgres-execution", "run-0").expect("execution");
    let mut view = execution_view(&execution, scope.clone());
    let execution_context = execution_node_context(&scope, &execution);
    let started = store
        .start(
            &execution_context,
            StartRequest::new(view.clone(), Vec::new()),
        )
        .await
        .expect("start execution");
    circuit_breaker_admissions_are_idempotent_and_bound_to_the_policy(&store, &execution_context)
        .await;
    assert_eq!(started.outcome, InvocationOutcome::Created);

    // Arrange
    let scheduler_a = PostgresScheduler::new(store.clone());
    let scheduler_b = PostgresScheduler::new(store.clone());
    let schedule_request = ScheduleRequest {
        execution: execution.clone(),
        invocation_id: "postgres-schedule-invocation".into(),
        node_id: "node-a".into(),
        node: NodeDefinition::default(),
        wake_at: Utc::now(),
        payload: Default::default(),
    };

    // Act
    let schedule_id = scheduler_a
        .schedule(&execution_context, None, schedule_request.clone())
        .await
        .expect("persist schedule");
    let duplicate_schedule_id = scheduler_b
        .schedule(&execution_context, None, schedule_request)
        .await
        .expect("deduplicate schedule on second host");
    let (claims_a, claims_b) = tokio::join!(
        scheduler_a.claim_due(
            &execution_context,
            "scheduler-a",
            TimeDuration::from_secs(30),
            1,
        ),
        scheduler_b.claim_due(
            &execution_context,
            "scheduler-b",
            TimeDuration::from_secs(30),
            1,
        ),
    );
    let claims_a = claims_a.expect("first host claims due schedule");
    let claims_b = claims_b.expect("second host checks due schedule");
    let claim_count = claims_a.len() + claims_b.len();
    let claimed_by_a = !claims_a.is_empty();
    let claimed = claims_a
        .into_iter()
        .chain(claims_b)
        .next()
        .expect("one host claims one schedule occurrence");
    let no_duplicate_claim = scheduler_b
        .claim_due(
            &execution_context,
            "scheduler-b",
            TimeDuration::from_secs(30),
            1,
        )
        .await
        .expect("second host cannot claim the live lease");
    let (active_scheduler, active_holder, stale_holder) = if claimed_by_a {
        (&scheduler_a, "scheduler-a", "scheduler-b")
    } else {
        (&scheduler_b, "scheduler-b", "scheduler-a")
    };
    let stale_schedule_completion = active_scheduler
        .complete(&schedule_id, stale_holder, claimed.fencing_token)
        .await;
    active_scheduler
        .complete(&schedule_id, active_holder, claimed.fencing_token)
        .await
        .expect("complete the schedule with the active lease");

    // Assert
    assert_eq!(schedule_id, duplicate_schedule_id);
    assert_eq!(claim_count, 1);
    assert!(no_duplicate_claim.is_empty());
    assert!(matches!(
        stale_schedule_completion,
        Err(CoreError::InvalidFencing)
    ));

    // Act
    let reopened = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("reopen second host");
    let loaded = reopened
        .load(&execution_context, &execution)
        .await
        .expect("load reopened execution")
        .expect("execution exists after reopen");
    assert_eq!(loaded.revision, 1);
    deployment_registry_is_shared_and_fenced(&store, &reopened).await;

    // Arrange
    let activation_store =
        PostgresDurableActivationStore::new(store.clone()).expect("selected schema module");
    let renewal_intent = activation_intent("wrong-worker-renewal");
    let queued_renewal = activation_store
        .enqueue(renewal_intent)
        .await
        .expect("enqueue activation for worker identity validation");
    let claimed_renewal = activation_store
        .claim_batch(activation_claim(
            &queued_renewal.intent.activation_id,
            "worker-session",
        ))
        .await
        .expect("claim activation for worker identity validation")
        .into_iter()
        .next()
        .expect("activation is claimed")
        .record;

    // Act
    let mismatched_renewal = activation_store
        .renew(DurableActivationRenewal {
            activation_id: queued_renewal.intent.activation_id,
            worker_instance_id: "another-worker-instance".into(),
            session_id: claimed_renewal.session_id.clone().expect("session id"),
            lease_token: claimed_renewal.lease_token.clone().expect("lease token"),
            fence: claimed_renewal.fence,
            lease_duration_ms: 30_000,
        })
        .await;

    // Assert
    assert!(matches!(
        mismatched_renewal,
        Err(DurableActivationError::StaleSession { .. })
    ));

    let first_host = store.clone();
    let second_host = reopened.clone();
    let first_claim = first_host.claim(&execution_context, claim_request(&execution, "host-a"));
    let second_claim = second_host.claim(&execution_context, claim_request(&execution, "host-b"));
    let (first_claim, second_claim) = tokio::join!(first_claim, second_claim);
    let first_claim = first_claim.expect("first claim request");
    let second_claim = second_claim.expect("second claim request");
    assert_eq!(
        usize::from(first_claim.is_some()) + usize::from(second_claim.is_some()),
        1
    );
    let old_claim = first_claim
        .or(second_claim)
        .expect("one host owns the claim");
    sqlx::query(
        "UPDATE flektor_node_claims SET expires_at = clock_timestamp() - interval '1 second'
         WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&old_claim.invocation_id)
    .execute(store.pool())
    .await
    .expect("expire prior node claim");
    let new_claim = reopened
        .claim(&execution_context, claim_request(&execution, "host-c"))
        .await
        .expect("reclaim expired claim")
        .expect("new owner receives claim");
    let active_claims = reopened
        .active_claims_for_execution(&execution_context, &execution, Utc::now())
        .await
        .expect("read active claims for migration planning");
    let expired_claims = reopened
        .active_claims_for_execution(
            &execution_context,
            &execution,
            new_claim.expires_at + chrono::Duration::seconds(1),
        )
        .await
        .expect("exclude expired claims from migration planning");
    let target_document = view.definition.as_ref().clone();
    let target_artifact =
        DefinitionArtifact::from_workflow_document(&target_document, DefinitionProvenance::local());
    let target = WorkflowRegistration {
        scope: scope.clone(),
        definition_id: "postgres-conformance".into(),
        version: Version::new(2, 0, 0),
        version_tag: None,
        source_ref: None,
        artifact: target_artifact,
        lifecycle: DefinitionLifecycle::Validated,
        program: WorkflowProgram::Graph {
            document: target_document,
        },
        invocation_triggers: Vec::new(),
        migration_map: None,
    };
    let migration_plan = MigrationPlan::build(
        &view,
        &target,
        &active_claims,
        None,
        Utc::now(),
        chrono::Duration::minutes(15),
    )
    .expect("PostgreSQL migration plan conformance");
    assert_eq!(active_claims.len(), 1);
    assert_eq!(active_claims[0].invocation_id, new_claim.invocation_id);
    assert!(expired_claims.is_empty());
    assert_eq!(migration_plan.class, MigrationPlanStatus::Blocked);
    assert_eq!(migration_plan.blockers[0].code, "active_lease");
    view.revision = 2;
    view.status = WorkflowStatus::Paused;
    view.metadata.now = Some(Utc::now());
    let mut stale_delta = TransitionDelta::from_transition(
        &loaded,
        &view,
        "stale-fence-transition",
        execution.clone(),
        Some(old_claim.invocation_id.clone()),
        Some(FencingToken(old_claim.fencing_token.0)),
        None,
    )
    .expect("stale claim transition");
    stale_delta.engine_instance_id = old_claim.engine_instance_id.clone();
    stale_delta.engine_epoch = old_claim.engine_epoch;
    let stale_commit = store
        .commit_delta(&execution_context, stale_delta, Effects::default())
        .await;

    let receipt_identity = ControlReceiptIdentity {
        scope: scope.clone(),
        execution: execution.clone(),
        command_id: "atomic-control".into(),
    };
    let receipt_request = ControlReceiptClaimRequest {
        identity: receipt_identity.clone(),
        fingerprint: format!("sha256:{}", "d".repeat(64)),
        owner_id: "control-host".into(),
        lease_ms: 30_000,
    };
    let expired_receipt_claim = match store
        .claim_scoped_control_receipt(receipt_request.clone())
        .await
        .expect("claim control receipt")
    {
        ControlReceiptClaimOutcome::Claimed { claim } => claim,
        outcome => panic!("expected a new control receipt claim, got {outcome:?}"),
    };
    sqlx::query(
        "UPDATE flektor_scoped_control_receipts
         SET expires_at = clock_timestamp() - interval '1 second'
         WHERE command_id = $1 AND execution_id = $2 AND run_id = $3",
    )
    .bind(&receipt_identity.command_id)
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .execute(store.pool())
    .await
    .expect("expire control receipt claim");
    let mut delta = TransitionDelta::from_transition(
        &loaded,
        &view,
        "atomic-transition",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("build transition delta");
    delta.control_receipt = Some(ControlReceiptCommit {
        claim: expired_receipt_claim,
        receipt_template: b"receipt-v1".to_vec(),
    });
    let failed_atomic_commit = store
        .commit_delta(
            &execution_context,
            delta.clone(),
            Effects {
                jobs: vec![Job {
                    schema_version: NORMALIZED_SCHEMA_VERSION,
                    execution: execution.clone(),
                    invocation_id: InvocationId::new("outbox-job").expect("job invocation id"),
                    namespace: "test".into(),
                    environment: "integration".into(),
                    enqueued_at: None,
                    generation: 1,
                    definition_hash: DefinitionHash::legacy_empty(),
                    transition_id: TransitionId::new("atomic-transition")
                        .expect("job transition id"),
                    node: JobNodeRef::named("node-a").expect("job node reference"),
                    kind: JobKind::Run,
                }],
                ..Effects::default()
            },
        )
        .await;
    let unchanged = store
        .load(&execution_context, &execution)
        .await
        .expect("load after rollback")
        .expect("execution retained after rollback");
    let event_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_events WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(store.pool())
    .await
    .expect("count journal events");
    let queued_jobs_after_rollback: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2 AND transition_id = $3",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind("atomic-transition")
    .fetch_one(store.pool())
    .await
    .expect("count jobs after transaction rollback");
    assert_eq!(queued_jobs_after_rollback, 0);

    let current_receipt_claim = match store
        .claim_scoped_control_receipt(receipt_request)
        .await
        .expect("reclaim expired receipt")
    {
        ControlReceiptClaimOutcome::Claimed { claim } => claim,
        outcome => panic!("expected an expired receipt to be reclaimable, got {outcome:?}"),
    };
    delta.control_receipt = Some(ControlReceiptCommit {
        claim: current_receipt_claim,
        receipt_template: b"receipt-v1".to_vec(),
    });
    sqlx::query(
        "WITH scopes(organization_id) AS (
            VALUES ('test-org'::text), ('other-org'::text)
         )
         INSERT INTO flektor_scoped_control_receipts
            (organization_id, project_id, environment, execution_id, run_id, command_id,
             fingerprint, owner_id, fence, expires_at, receipt, applied_revision, applied_at)
         SELECT scopes.organization_id, 'postgres', 'integration', $1, $2,
                'prune-seed-' || scopes.organization_id || '-' || seed.i,
                'fingerprint', 'seed-owner', 1, clock_timestamp() + interval '1 hour',
                decode('01', 'hex'), 1,
                clock_timestamp() - make_interval(secs => seed.i)
         FROM scopes CROSS JOIN generate_series(1, 4096) AS seed(i)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .execute(store.pool())
    .await
    .expect("seed completed receipts for independent product scopes");
    let mut unadmitted_update_delta = delta.clone();
    unadmitted_update_delta.message_update = Some(MessageUpdateCompletionCommit {
        update_id: "update-v1".into(),
        completion: UpdateCompletion {
            result: Ok(serde_json::Value::Null),
            event: None,
            context: None,
            variables: None,
            metadata: None,
        },
    });
    let unadmitted_update = reopened
        .commit_delta(
            &execution_context,
            unadmitted_update_delta,
            Effects::default(),
        )
        .await;
    assert!(matches!(
        unadmitted_update,
        Err(CoreError::MessageUpdateNotFound)
    ));
    let effects = Effects {
        jobs: vec![Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: execution.clone(),
            invocation_id: InvocationId::new("outbox-job").expect("job invocation id"),
            namespace: "test".into(),
            environment: "integration".into(),
            enqueued_at: None,
            generation: 1,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new("atomic-transition").expect("job transition id"),
            node: JobNodeRef::named("node-a").expect("job node reference"),
            kind: JobKind::Run,
        }],
        ..Effects::default()
    };
    let uncertain_response = store
        .commit_delta(&execution_context, delta.clone(), effects.clone())
        .await
        .expect("commit snapshot, journal, receipt, and outbox atomically");
    // Arrange: drop the successful response to simulate a lost commit acknowledgement.
    drop(uncertain_response);
    let retained_receipts: Vec<(String, i64)> = sqlx::query_as(
        "SELECT organization_id, COUNT(*)
         FROM flektor_scoped_control_receipts
         WHERE organization_id IN ('test-org', 'other-org') AND receipt IS NOT NULL
         GROUP BY organization_id ORDER BY organization_id",
    )
    .fetch_all(store.pool())
    .await
    .expect("count retained receipts by scope");
    let duplicate = reopened
        .commit_delta(&execution_context, delta.clone(), effects.clone())
        .await
        .expect("retry an uncertain commit");
    let durable_job_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2 AND transition_id = $3",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind("atomic-transition")
    .fetch_one(store.pool())
    .await
    .expect("count durable transition jobs");
    let outbox_sweep_count = store
        .sweep_outbox(&execution_context)
        .await
        .expect("sweep does not count pending rows as published");
    let mut conflict_delta = delta.clone();
    conflict_delta
        .control_receipt
        .as_mut()
        .expect("receipt commit")
        .receipt_template = b"conflict".to_vec();
    let conflicting_retry = reopened
        .commit_delta(&execution_context, conflict_delta, effects)
        .await;
    let journal = reopened
        .replay_events(&execution_context, &execution)
        .await
        .expect("replay journal");
    let page = reopened
        .replay_events_page(&execution_context, &execution, None, 1)
        .await
        .expect("read first journal page");
    let first_synthetic_sequence = journal
        .last()
        .map(|event| event.sequence + 1)
        .expect("journal event");
    sqlx::query(
        "INSERT INTO flektor_execution_events
            (execution_id, run_id, sequence, transition_id, revision, event_json, created_at)
         SELECT seed.execution_id, seed.run_id, generated.sequence,
                'timeline-page-' || generated.sequence::text, generated.sequence + 1,
                jsonb_set(
                    jsonb_set(
                        jsonb_set(seed.event_json, '{sequence}', to_jsonb(generated.sequence)),
                        '{revision}', to_jsonb(generated.sequence + 1)
                    ),
                    '{transitionId}', to_jsonb('timeline-page-' || generated.sequence::text)
                ),
                clock_timestamp()
         FROM (
            SELECT execution_id, run_id, event_json
            FROM flektor_execution_events
            WHERE execution_id = $1 AND run_id = $2
            ORDER BY sequence LIMIT 1
         ) AS seed
         CROSS JOIN generate_series($3::bigint, 130::bigint) AS generated(sequence)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(i64::try_from(first_synthetic_sequence).expect("journal sequence fits"))
    .execute(reopened.pool())
    .await
    .expect("seed a journal longer than one replay page");
    let mut page_cursor = None;
    let mut page_sequences = Vec::new();
    loop {
        let bounded_page = reopened
            .replay_events_page(&execution_context, &execution, page_cursor, 32)
            .await
            .expect("read a bounded replay page");
        assert!(bounded_page.events.len() <= 32);
        if bounded_page.events.is_empty() {
            break;
        }
        let last_sequence = bounded_page.events.last().expect("non-empty page").sequence;
        assert_eq!(bounded_page.next_sequence, Some(last_sequence));
        page_sequences.extend(bounded_page.events.iter().map(|event| event.sequence));
        page_cursor = bounded_page.next_sequence;
    }
    let receipt = reopened
        .lookup_scoped_control_receipt(&receipt_identity)
        .await
        .expect("look up control receipt")
        .expect("receipt persisted");

    assert_eq!(durable_job_count, 1);
    assert!(!duplicate.committed);

    let listed = [
        ExecutionListCase::new("list-a-running", "workflow-a", WorkflowStatus::Running),
        ExecutionListCase::new("list-a-paused", "workflow-a", WorkflowStatus::Paused),
        ExecutionListCase::new("list-b-running", "workflow-b", WorkflowStatus::Running),
    ];
    for case in &listed {
        store
            .start(
                &execution_context,
                StartRequest::new(case.view(&scope), Vec::new()),
            )
            .await
            .expect("start execution for list filter matrix");
    }
    let list_all = store
        .list_executions(&execution_context, None, &[], 10)
        .await
        .expect("list without optional filters");
    let list_workflow = store
        .list_executions(&execution_context, Some("workflow-a"), &[], 10)
        .await
        .expect("filter by workflow");
    let list_status = store
        .list_executions(&execution_context, None, &["running".into()], 10)
        .await
        .expect("filter by status");
    let list_both = store
        .list_executions(
            &execution_context,
            Some("workflow-a"),
            &["paused".into()],
            10,
        )
        .await
        .expect("filter by workflow and status");
    let list_empty = store
        .list_executions(&execution_context, Some("missing"), &["failed".into()], 10)
        .await
        .expect("empty filter result");
    let list_limited = store
        .list_executions(&execution_context, None, &[], 1)
        .await
        .expect("limit list page");

    let scan_scope =
        ProductScope::new("scan-org", "scan-project", "test").expect("execution scan scope");
    let scan_execution = ExecutionRef::new("scan-context", "run-0").expect("scan context");
    let scan_context = execution_node_context(&scan_scope, &scan_execution);
    let scan_time = Utc::now();
    for case in [
        ExecutionListCase::new("scan-a", "workflow", WorkflowStatus::Running),
        ExecutionListCase::new("scan-z", "workflow", WorkflowStatus::Running),
        ExecutionListCase::new("scan-middle", "workflow", WorkflowStatus::Running),
    ] {
        let mut view = case.view(&scan_scope);
        view.metadata.now = Some(scan_time);
        store
            .start(&scan_context, StartRequest::new(view, Vec::new()))
            .await
            .expect("start scan fixture execution");
    }
    let scan_first = store
        .list_execution_scan_page(&scan_context, None, 2)
        .await
        .expect("read first execution recovery page");
    let scan_cursor = scan_first
        .next_cursor
        .clone()
        .expect("scan has another page");
    let scan_second = store
        .list_execution_scan_page(&scan_context, Some(&scan_cursor), 2)
        .await
        .expect("read second execution recovery page");
    let scan_ids = scan_first
        .executions
        .iter()
        .chain(&scan_second.executions)
        .map(|view| view.execution.execution_id.as_str())
        .collect::<Vec<_>>();
    sqlx::query(
        "UPDATE flektor_executions SET view_json = 'null'::jsonb
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = 'scan-z'",
    )
    .bind(&scan_scope.organization_id)
    .bind(&scan_scope.project_id)
    .bind(&scan_scope.environment)
    .execute(store.pool())
    .await
    .expect("corrupt one scan snapshot");
    let scan_after_corruption = store
        .list_executions(&scan_context, None, &[], 10)
        .await
        .expect("skip one corrupt snapshot during listing");

    let other_activation_store =
        PostgresDurableActivationStore::new(reopened.clone()).expect("selected schema module");
    let activation_id = "postgres-activation";
    let intent = activation_intent(activation_id);
    let enqueued = activation_store
        .enqueue(intent.clone())
        .await
        .expect("enqueue durable activation");
    let enqueued_status = activation_store
        .activation_status(activation_id)
        .await
        .expect("read activation status")
        .expect("PostgreSQL status projection");
    let repeated_enqueue = other_activation_store
        .enqueue(intent.clone())
        .await
        .expect("repeat idempotent enqueue");
    let mut conflicting_intent = intent;
    conflicting_intent.task = b"different intent".to_vec();
    let intent_conflict = other_activation_store.enqueue(conflicting_intent).await;
    let first_claim = activation_store.claim_batch(activation_claim(activation_id, "session-a"));
    let second_claim =
        other_activation_store.claim_batch(activation_claim(activation_id, "session-b"));
    let (first_claim, second_claim) = tokio::join!(first_claim, second_claim);
    let first_claim = first_claim.expect("first activation claim");
    let second_claim = second_claim.expect("second activation claim");
    assert_eq!(first_claim.len() + second_claim.len(), 1);
    let claimed = first_claim
        .into_iter()
        .chain(second_claim)
        .next()
        .expect("one host claims activation")
        .record;
    let old_activation_claim = claimed.clone();
    sqlx::query(
        r#"UPDATE flektor_durable_activations
         SET lease_expires_at = clock_timestamp() - interval '1 second',
             record_json = jsonb_set(record_json, '{leaseExpiresAt}', '"2000-01-01T00:00:00Z"'::jsonb)
         WHERE activation_id = $1"#,
    )
    .bind(activation_id)
    .execute(store.pool())
    .await
    .expect("expire activation lease");
    let restarted_activation_storage = PostgresStorage::connect(options.clone(), &resolver)
        .await
        .expect("reconnect PostgreSQL activation dispatcher after restart");
    let restarted_activation_store =
        PostgresDurableActivationStore::new(restarted_activation_storage.clone())
            .expect("selected schema module");
    let recovered = restarted_activation_store
        .recover_expired(32)
        .await
        .expect("restarted dispatcher recovers expired activation");
    let no_recovery = other_activation_store
        .recover_expired(0)
        .await
        .expect("zero recovery limit is a no-op");
    let reclaimed = restarted_activation_store
        .claim_batch(activation_claim(activation_id, "session-reclaimed"))
        .await
        .expect("reclaim recovered activation")
        .into_iter()
        .next()
        .expect("recovered activation claimed")
        .record;
    let reclaimed_status = other_activation_store
        .activation_status(activation_id)
        .await
        .expect("read reclaimed activation status")
        .expect("PostgreSQL status projection");
    let stale_activation_accept = activation_store
        .accept(ActivationReceipt {
            activation_id: activation_id.into(),
            session_id: old_activation_claim
                .session_id
                .clone()
                .expect("old session"),
            lease_token: old_activation_claim
                .lease_token
                .clone()
                .expect("old lease token"),
            fence: old_activation_claim.fence,
            accepted: true,
            error: None,
        })
        .await;
    let stale_activation_completion = activation_store
        .complete(ActivationCompletion {
            activation_id: activation_id.into(),
            session_id: old_activation_claim
                .session_id
                .clone()
                .expect("old session"),
            lease_token: old_activation_claim
                .lease_token
                .clone()
                .expect("old lease token"),
            fence: old_activation_claim.fence,
            outcome: ActivationOutcome::Succeeded(b"stale completion".to_vec()),
        })
        .await;
    let reconciled = activation_store
        .reconcile(DurableActivationReconcileRequest {
            worker_id: "worker-a".into(),
            worker_instance_id: "worker-instance-reconnected".into(),
            session_id: "session-reconnected".into(),
            engine_instance_id: "engine-reconnected".into(),
            engine_epoch: 2,
            lease_duration_ms: 30_000,
            manifest: vec![WorkerActivationReference {
                activation_id: activation_id.into(),
                lease_token: reclaimed
                    .lease_token
                    .clone()
                    .expect("reclaimed lease token"),
                fence: reclaimed.fence,
            }],
        })
        .await
        .expect("reconcile a lease after worker reconnect");
    let reconciled = reconciled
        .into_iter()
        .next()
        .expect("reconciled activation");
    let released = activation_store
        .release(DurableActivationReleaseRequest {
            activation_id: activation_id.into(),
            session_id: "session-reconnected".into(),
            lease_token: reconciled
                .lease_token
                .clone()
                .expect("reconciled lease token"),
            fence: reconciled.fence,
        })
        .await
        .expect("release an activation lease");
    let repeated_release = activation_store
        .release(DurableActivationReleaseRequest {
            activation_id: activation_id.into(),
            session_id: "session-reconnected".into(),
            lease_token: "already-released".into(),
            fence: released.fence,
        })
        .await
        .expect("releasing a pending activation is idempotent");
    let rejected_claim = activation_store
        .claim_batch(activation_claim(activation_id, "session-rejected"))
        .await
        .expect("claim released activation")
        .into_iter()
        .next()
        .expect("released activation claimed")
        .record;
    let rejected = activation_store
        .accept(ActivationReceipt {
            activation_id: activation_id.into(),
            session_id: "session-rejected".into(),
            lease_token: rejected_claim
                .lease_token
                .clone()
                .expect("rejected claim token"),
            fence: rejected_claim.fence,
            accepted: false,
            error: Some(Box::new(FlektorError::new(
                ErrorCode::NodeFailed,
                ErrorPhase::NodeRun,
                "worker rejected activation",
            ))),
        })
        .await
        .expect("rejected activation returns to pending");
    let reclaimed = activation_store
        .claim_batch(activation_claim(activation_id, "session-reclaimed"))
        .await
        .expect("reclaim rejected activation")
        .into_iter()
        .next()
        .expect("rejected activation reclaimed")
        .record;
    let accepted = activation_store
        .accept(ActivationReceipt {
            activation_id: activation_id.into(),
            session_id: "session-reclaimed".into(),
            lease_token: reclaimed.lease_token.clone().expect("new lease token"),
            fence: reclaimed.fence,
            accepted: true,
            error: None,
        })
        .await
        .expect("accept reclaimed activation");
    let wrong_worker_renewal = activation_store
        .renew(DurableActivationRenewal {
            activation_id: activation_id.into(),
            worker_instance_id: "different-worker-instance".into(),
            session_id: "session-reclaimed".into(),
            lease_token: accepted.lease_token.clone().expect("accepted lease token"),
            fence: accepted.fence,
            lease_duration_ms: 30_000,
        })
        .await;
    let renewed = activation_store
        .renew(DurableActivationRenewal {
            activation_id: activation_id.into(),
            worker_instance_id: "worker-instance-a".into(),
            session_id: "session-reclaimed".into(),
            lease_token: accepted.lease_token.clone().expect("accepted lease token"),
            fence: accepted.fence,
            lease_duration_ms: 30_000,
        })
        .await
        .expect("renew current activation lease");
    let completion = ActivationCompletion {
        activation_id: activation_id.into(),
        session_id: "session-reclaimed".into(),
        lease_token: renewed
            .record
            .lease_token
            .clone()
            .expect("renewed lease token"),
        fence: renewed.record.fence,
        outcome: ActivationOutcome::Succeeded(b"complete".to_vec()),
    };
    let completed = other_activation_store
        .complete(completion.clone())
        .await
        .expect("complete activation");
    let duplicate_completion = activation_store
        .complete(completion)
        .await
        .expect("retry activation completion");
    let semantic = activation_store
        .mark_semantic_committed(SemanticCommitRequest {
            activation_id: activation_id.into(),
            transition_id: "activation-transition".into(),
            transition_revision: 2,
        })
        .await
        .expect("retain semantic commit");
    let semantic_status = other_activation_store
        .activation_status(activation_id)
        .await
        .expect("read semantic activation status")
        .expect("PostgreSQL status projection");
    let purged = other_activation_store
        .purge_terminal(chrono::Duration::zero(), 32)
        .await
        .expect("purge semantically committed activation");
    let no_purge = other_activation_store
        .purge_terminal(chrono::Duration::zero(), 0)
        .await
        .expect("zero purge limit is a no-op");
    let negative_retention = other_activation_store
        .purge_terminal(chrono::Duration::seconds(-1), 1)
        .await;

    let cancelled_id = "cancelled-activation";
    activation_store
        .enqueue(activation_intent(cancelled_id))
        .await
        .expect("enqueue activation to cancel");
    let cancel_claim = activation_store
        .claim_batch(activation_claim(cancelled_id, "session-cancel"))
        .await
        .expect("claim activation to cancel")
        .into_iter()
        .next()
        .expect("activation to cancel is claimed")
        .record;
    let cancel_request = DurableActivationCancelRequest {
        activation_id: cancelled_id.into(),
        session_id: "session-cancel".into(),
        lease_token: cancel_claim
            .lease_token
            .clone()
            .expect("cancel lease token"),
        fence: cancel_claim.fence,
        reason: "operator requested cancellation".into(),
    };
    let cancelled = activation_store
        .cancel(cancel_request.clone())
        .await
        .expect("cancel active activation");
    let duplicate_cancel = activation_store
        .cancel(cancel_request.clone())
        .await
        .expect("repeat cancellation idempotently");
    let accept_cancelled = activation_store
        .accept(ActivationReceipt {
            activation_id: cancelled_id.into(),
            session_id: "session-cancel".into(),
            lease_token: cancel_claim
                .lease_token
                .clone()
                .expect("cancel lease token"),
            fence: cancel_claim.fence,
            accepted: true,
            error: None,
        })
        .await
        .expect("cancelled activation remains terminal");

    let failed_id = "failed-activation";
    activation_store
        .enqueue(activation_intent(failed_id))
        .await
        .expect("enqueue activation that fails");
    let failed_claim = activation_store
        .claim_batch(activation_claim(failed_id, "session-failed"))
        .await
        .expect("claim activation that fails")
        .into_iter()
        .next()
        .expect("failed activation claimed")
        .record;
    let failed_completion = ActivationCompletion {
        activation_id: failed_id.into(),
        session_id: "session-failed".into(),
        lease_token: failed_claim
            .lease_token
            .clone()
            .expect("failed lease token"),
        fence: failed_claim.fence,
        outcome: ActivationOutcome::Failed(Box::new(FlektorError::new(
            ErrorCode::NodeFailed,
            ErrorPhase::NodeRun,
            "operator execution failed",
        ))),
    };
    let failed = activation_store
        .complete(failed_completion)
        .await
        .expect("persist failed activation");
    let terminal_cancel = activation_store
        .cancel(DurableActivationCancelRequest {
            activation_id: failed_id.into(),
            session_id: "session-failed".into(),
            lease_token: failed_claim
                .lease_token
                .clone()
                .expect("failed lease token"),
            fence: failed_claim.fence,
            reason: "late cancellation".into(),
        })
        .await;
    let failed_semantic = activation_store
        .mark_semantic_committed(SemanticCommitRequest {
            activation_id: failed_id.into(),
            transition_id: "failed-activation-transition".into(),
            transition_revision: 3,
        })
        .await
        .expect("retain semantic commit for a failed activation");

    let invalid_reconcile = activation_store
        .reconcile(DurableActivationReconcileRequest {
            worker_id: String::new(),
            worker_instance_id: "instance".into(),
            session_id: "session".into(),
            engine_instance_id: "engine".into(),
            engine_epoch: 1,
            lease_duration_ms: 30_000,
            manifest: Vec::new(),
        })
        .await;
    let invalid_cancel = activation_store
        .cancel(DurableActivationCancelRequest {
            activation_id: String::new(),
            session_id: String::new(),
            lease_token: String::new(),
            fence: 0,
            reason: String::new(),
        })
        .await;

    let backup = migrator
        .record_backup_point("backup-conformance")
        .await
        .expect("record backup consistency point");
    sqlx::raw_sql(RESTORE_FIXTURE)
        .execute(store.pool())
        .await
        .expect("load versioned restore fixture");
    migrator
        .mark_restore_pending("restore-fixture-v1")
        .await
        .expect("mark restored relays pending reconciliation");
    let readiness_while_restore_pending = store.verify_ready().await;
    assert!(matches!(
        readiness_while_restore_pending,
        Err(PostgresStorageError::RestoreReconciliationRequired)
    ));
    assert!(readiness_resource.health().await.is_err());
    migrator
        .mark_restore_reconciled("restore-fixture-v1")
        .await
        .expect("mark restored relays reconciled");
    store
        .verify_ready()
        .await
        .expect("readiness resumes after relay reconciliation");
    let restore_state = sqlx::query(
        "SELECT restored_at, reconciled_at FROM flektor_storage_backup_points WHERE backup_id = $1",
    )
    .bind("restore-fixture-v1")
    .fetch_one(store.pool())
    .await
    .expect("read restore reconciliation state");
    let restored_at: Option<chrono::DateTime<Utc>> = restore_state
        .try_get("restored_at")
        .expect("restored timestamp");
    let reconciled_at: Option<chrono::DateTime<Utc>> = restore_state
        .try_get("reconciled_at")
        .expect("reconciled timestamp");
    let pending_job_outbox_after_restore: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(store.pool())
    .await
    .expect("count deliverable jobs after restore reconciliation");

    // Assert
    assert_eq!(started.view.revision, 1);
    assert!(matches!(stale_commit, Err(CoreError::InvalidFencing)));
    assert_eq!(new_claim.fencing_token.0, old_claim.fencing_token.0 + 1);
    assert!(matches!(
        failed_atomic_commit,
        Err(CoreError::InvalidFencing)
    ));
    assert_eq!(unchanged.revision, 1);
    assert_eq!(event_count, 1);
    assert!(!duplicate.committed);
    assert_eq!(outbox_sweep_count, 0);
    assert_eq!(
        retained_receipts,
        vec![("other-org".into(), 4096), ("test-org".into(), 4096)]
    );
    assert_eq!(duplicate.view.revision, 2);
    assert!(matches!(
        conflicting_retry,
        Err(CoreError::ExecutionConflict)
    ));
    assert_eq!(journal.len(), 2);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.next_sequence, Some(0));
    assert_eq!(page_sequences, (0_u64..=130).collect::<Vec<_>>());
    assert_eq!(receipt.receipt, b"receipt-v1");
    assert_eq!(list_all.len(), 4);
    assert_eq!(list_workflow.len(), 2);
    assert_eq!(list_status.len(), 2);
    assert_eq!(list_both.len(), 1);
    assert!(list_empty.is_empty());
    assert_eq!(list_limited.len(), 1);
    assert_eq!(scan_ids, ["scan-a", "scan-middle", "scan-z"]);
    assert!(scan_second.next_cursor.is_none());
    assert_eq!(scan_after_corruption.len(), 2);
    assert_eq!(enqueued, repeated_enqueue);
    assert_eq!(enqueued_status.state, DurableActivationState::Pending);
    assert_eq!(reclaimed_status.state, DurableActivationState::Leased);
    assert_eq!(
        semantic_status.state,
        DurableActivationState::SemanticCommitted
    );
    assert_eq!(semantic_status.terminal_outcome, semantic.terminal_outcome);
    assert!(matches!(
        intent_conflict,
        Err(DurableActivationError::DuplicateIntent { .. })
    ));
    assert!(no_recovery.is_empty());
    assert_eq!(recovered.len(), 1);
    assert!(matches!(
        stale_activation_accept,
        Err(DurableActivationError::StaleSession { .. })
            | Err(DurableActivationError::StaleFence { .. })
    ));
    assert!(matches!(
        stale_activation_completion,
        Err(DurableActivationError::StaleSession { .. })
            | Err(DurableActivationError::StaleFence { .. })
    ));
    assert_eq!(
        reconciled.session_id.as_deref(),
        Some("session-reconnected")
    );
    assert_eq!(released.state, DurableActivationState::Pending);
    assert_eq!(repeated_release, released);
    assert_eq!(rejected.state, DurableActivationState::Pending);
    assert!(matches!(
        wrong_worker_renewal,
        Err(DurableActivationError::StaleSession { .. })
    ));
    assert_eq!(completed, duplicate_completion);
    assert_eq!(semantic.state, DurableActivationState::SemanticCommitted);
    assert_eq!(purged, 1);
    assert_eq!(no_purge, 0);
    assert!(matches!(
        negative_retention,
        Err(DurableActivationError::Validation(_))
    ));
    assert_eq!(cancelled.state, DurableActivationState::Cancelled);
    assert_eq!(duplicate_cancel, cancelled);
    assert_eq!(accept_cancelled, cancelled);
    assert_eq!(failed.state, DurableActivationState::Failed);
    assert!(matches!(
        terminal_cancel,
        Err(DurableActivationError::TerminalConflict { .. })
    ));
    assert_eq!(
        failed_semantic.state,
        DurableActivationState::SemanticCommitted
    );
    assert!(matches!(
        invalid_reconcile,
        Err(DurableActivationError::Validation(_))
    ));
    assert!(matches!(
        invalid_cancel,
        Err(DurableActivationError::Validation(_))
    ));
    assert!(!backup.wal_lsn.is_empty());
    assert!(restored_at.is_some() && reconciled_at.is_some());
    assert_eq!(pending_job_outbox_after_restore, 1);

    let original_checksum: String =
        sqlx::query_scalar("SELECT checksum FROM flektor_schema_migrations WHERE module = 'core'")
            .fetch_one(store.pool())
            .await
            .expect("read original migration checksum");
    sqlx::query(
        "UPDATE flektor_schema_migrations SET checksum = 'sha256:tampered' WHERE module = 'core'",
    )
    .execute(store.pool())
    .await
    .expect("tamper migration checksum fixture");
    assert!(matches!(
        migrator.verify().await,
        Err(PostgresStorageError::SchemaIncompatible)
    ));
    sqlx::query("UPDATE flektor_schema_migrations SET checksum = $1 WHERE module = 'core'")
        .bind(original_checksum)
        .execute(store.pool())
        .await
        .expect("restore migration checksum");
    sqlx::query(
        "INSERT INTO flektor_schema_migrations
         (module, version, checksum, oldest_reader_version)
         VALUES ('core', 90001, 'sha256:newer', 90001)",
    )
    .execute(store.pool())
    .await
    .expect("install newer-schema fixture");
    assert!(matches!(
        migrator.migrate().await,
        Err(PostgresStorageError::SchemaIncompatible)
    ));
    sqlx::query("DELETE FROM flektor_schema_migrations WHERE version = 90001")
        .execute(store.pool())
        .await
        .expect("remove newer-schema fixture");

    let role_connection = PgPoolOptions::new()
        .connect(&resolver.dsn)
        .await
        .expect("connect with migration owner");
    sqlx::query("CREATE ROLE flektor_test_readiness LOGIN PASSWORD 'test-only'")
        .execute(&role_connection)
        .await
        .expect("create readiness role");
    sqlx::query("GRANT CONNECT ON DATABASE postgres TO flektor_test_readiness")
        .execute(&role_connection)
        .await
        .expect("grant database connect");
    sqlx::query("GRANT USAGE ON SCHEMA public TO flektor_test_readiness")
        .execute(&role_connection)
        .await
        .expect("grant schema usage");
    let mut limited_dsn = resolver.dsn.clone();
    limited_dsn = limited_dsn.replace("postgres:postgres@", "flektor_test_readiness:test-only@");
    let limited_pool = PgPoolOptions::new()
        .connect(&limited_dsn)
        .await
        .expect("connect readiness role");
    assert!(matches!(
        PostgresMigrator::new(limited_pool.clone()).verify().await,
        Err(PostgresStorageError::InsufficientPrivilege)
    ));
    limited_pool.close().await;
    sqlx::query("DROP OWNED BY flektor_test_readiness")
        .execute(&role_connection)
        .await
        .expect("remove readiness grants");
    sqlx::query("DROP ROLE flektor_test_readiness")
        .execute(&role_connection)
        .await
        .expect("drop readiness role");
    role_connection.close().await;
}

#[tokio::test]
async fn postgres_migrations_and_authorities_pass_service_conformance() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP postgres conformance: set FLEKTOR_TEST_SERVICES=1 to run PostgreSQL services"
        );
        return;
    }
    Box::pin(run_postgres_conformance()).await;
}

#[tokio::test]
async fn invalid_connection_errors_do_not_expose_credentials() {
    // Arrange
    let resolver = TestSecretResolver {
        dsn: "postgres://user:private-password@127.0.0.1:invalid/database".into(),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresModuleSet::all())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");

    // Act
    let error = match PostgresStorage::connect(options, &resolver).await {
        Ok(_) => panic!("invalid port must be rejected"),
        Err(error) => error,
    };
    let rendered = format!("{error:?} {error}");

    // Assert
    assert!(matches!(error, PostgresStorageError::InvalidConnection));
    assert!(!rendered.contains("private-password"));
    assert!(!rendered.contains("127.0.0.1"));
}

#[tokio::test]
async fn tls_certificate_options_are_applied_before_connection_errors_are_redacted() {
    // Arrange
    let resolver = TestSecretResolver {
        dsn: "postgres://user:private-password@127.0.0.1:1/database".into(),
    };
    let tls_options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresModuleSet::all())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: Some(PathBuf::from("/tmp/postgres-root.crt")),
            client_certificate: Some(PathBuf::from("/tmp/postgres-client.crt")),
            client_key: Some(PathBuf::from("/tmp/postgres-client.key")),
        })
        .expect("paired client certificates are valid");

    // Act
    let tls_result = PostgresStorage::connect(tls_options, &resolver).await;

    // Assert
    assert!(tls_result.is_err());
}

#[test]
fn postgres_options_redact_the_secret_handle_and_enforce_ranges() {
    // Arrange
    let options =
        PostgresOptions::new("postgres/production-dsn").with_modules(PostgresModuleSet::all());

    // Act
    let debug = format!("{options:?}");
    let invalid = options.with_statement_timeout_ms(3_600_001);

    // Assert
    assert!(!debug.contains("postgres/production-dsn"));
    assert!(debug.contains("<secret handle>"));
    assert!(matches!(
        invalid,
        Err(PostgresStorageError::InvalidOption {
            name: "statementTimeoutMs"
        })
    ));
}
