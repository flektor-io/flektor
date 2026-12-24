#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use futures::stream::pending as StreamPending;
use std::env::var as EnvVar;
use std::{collections::BTreeSet, net::SocketAddr, process::Command, sync::Arc, time::Duration};
use tokio::task::yield_now as TaskYieldNow;

use async_trait::async_trait;
use chrono::Utc;
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope, WorkerSelector},
    deployment::{BuildState, DeploymentId, RolloutDecision, SetBuildStateRequest},
    node::{NodeDispatch, NodeDispatchMode},
    state::{ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot},
    utils::Version,
    workflow::{Workflow, WorkflowDocument},
};
use flektor_contracts::ports::{
    ACTIVE_ACTIVE_ENGINE_CAPABILITY, ActivationCompletion, ActivationOutcome, ActivationReceipt,
    DeploymentMutationIdentity, DeploymentRegistryPort, DurableActivationError,
    DurableActivationPort, ENGINE_CONTRACT_DIGEST, EngineActivation, EngineMembershipConfig,
    EngineMembershipPort, EngineRegistration, ExecutionJournalStore, ExecutionVisibilityQueryPort,
    PlacementPort, StartRequest, VisibilityFilter, VisibilityOrder, VisibilityQuery,
};
use flektor_contracts::ports::{
    GRAPH_NODE_CONTRACT_KIND, GraphNodeActivationPort, GraphNodeActivationRequest, GraphNodeResult,
    GraphNodeTask,
};
use flektor_host::protocol_impl::ServeError;
use flektor_host::protocol_impl::{
    CONTRACT_DIGEST, EngineDispatcher, EngineServerOptions, GraphNodeActivationBroker,
    PlacementWorkerAdmission, WorkerActivationBroker, WorkerActivationCommands,
    WorkerActivationEvents, WorkerActivationStreamRequest, serve_with_options,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresDeploymentRegistry, PostgresDurableActivationStore, PostgresMembership,
    PostgresModule, PostgresOptions, PostgresPlacement, PostgresStorage, PostgresTls,
    PostgresVisibilityIndexer, PostgresVisibilityQuery, TlsMode, VisibilityCursorKeys,
    VisibilityOptions,
};
use flektor_runtime::composition::internal::EngineCapabilities;
use flektor_sdk::{FlektorConnection, Scope};
use flektor_sdk::{
    plugins::api::{OperatorError, SecretHandleResolver},
    worker::{
        Activation, ActivationWorker, ActivationWorkerEvent, WorkerActivationCommand, WorkerHello,
    },
};
use futures::StreamExt;
use serde_json::{Value, json};
use sqlx::Row;
use testcontainers_modules::postgres::Postgres;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::timeout,
};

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

struct TestDispatcher;

#[async_trait]
impl EngineDispatcher for TestDispatcher {
    async fn invoke(&self, _operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        Ok(request.to_vec())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: Vec::new(),
            operators: Vec::new(),
            control_nodes: Vec::new(),
            operations: Vec::new(),
            ports: Vec::new(),
            modules: Vec::new(),
        }
    }

    async fn activation_stream_with_commands(
        &self,
        _request: WorkerActivationStreamRequest,
        mut commands: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        tokio::spawn(async move { while commands.next().await.is_some() {} });
        Ok(Box::pin(StreamPending()))
    }
}

async fn register_engine(
    membership: &PostgresMembership,
    context: &NodeContext,
    stable_id: &str,
    boot_id: &str,
) -> DeploymentMutationIdentity {
    let instance_id = format!("{stable_id}/{boot_id}");
    let registration = EngineRegistration {
        cluster_id: "host-worker-recovery-cluster".into(),
        instance_id: instance_id.clone(),
        pod_uid: None,
        process_boot_id: boot_id.into(),
        engine_version: "1.0.0".into(),
        contract_digest: ENGINE_CONTRACT_DIGEST.into(),
        capabilities: [ACTIVE_ACTIVE_ENGINE_CAPABILITY.into()]
            .into_iter()
            .collect(),
        claim_capacity: 4,
        registration_nonce: format!("{stable_id}-{boot_id}"),
    };
    let starting = membership
        .register(context, registration)
        .await
        .expect("register engine Host");
    let active = membership
        .activate(
            context,
            EngineActivation {
                instance_id: instance_id.clone(),
                epoch: starting.epoch,
                expected_revision: starting.revision,
            },
        )
        .await
        .expect("activate engine Host");
    DeploymentMutationIdentity {
        engine_instance_id: instance_id,
        engine_epoch: active.epoch,
    }
}

async fn start_worker_host(
    storage: &PostgresStorage,
    scope: &ProductScope,
    identity: &DeploymentMutationIdentity,
) -> (
    SocketAddr,
    Arc<WorkerActivationBroker>,
    JoinHandle<Result<(), ServeError>>,
) {
    let authority: Arc<dyn DurableActivationPort> = Arc::new(
        PostgresDurableActivationStore::new(storage.clone()).expect("selected schema module"),
    );
    let broker = Arc::new(
        WorkerActivationBroker::with_port(authority)
            .with_engine_identity(&identity.engine_instance_id, identity.engine_epoch)
            .expect("configure Host activation identity"),
    );
    let admission = Arc::new(
        PlacementWorkerAdmission::new(
            Arc::new(PostgresPlacement::new(storage.clone()).expect("selected schema module")),
            NodeContext::new(),
            WorkerSelector::default(),
            "default",
        )
        .with_deployment_registry(
            Arc::new(
                PostgresDeploymentRegistry::new(storage.clone()).expect("selected schema module"),
            ),
            scope.clone(),
        ),
    );
    let options = EngineServerOptions::new(Arc::new(TestDispatcher))
        .with_worker_admission(admission)
        .with_worker_broker(Arc::clone(&broker))
        .with_contract_digest(CONTRACT_DIGEST);
    let reservation = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve Host loopback port");
    let address = reservation.local_addr().expect("Host loopback address");
    drop(reservation);
    let server = tokio::spawn(serve_with_options(address, options));
    wait_for_listener(address).await;
    (address, broker, server)
}

async fn wait_for_listener(address: SocketAddr) {
    timeout(Duration::from_secs(5), async {
        loop {
            if TcpStream::connect(address).await.is_ok() {
                return;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("Host listener starts");
}

fn execution_context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope.clone_from(scope);
    context.execution.execution = execution.clone();
    context
}

fn visible_execution_view(
    execution: ExecutionRef,
    scope: ProductScope,
    pin: RolloutDecision,
) -> ExecutionView {
    let snapshot = FeatureDecisionSnapshot::empty();
    let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
        "execution": execution,
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": snapshot,
        "state": {"checkpoint": "before-remote-step"},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "metadata": {
            "namespace": "host-worker-recovery",
            "environment": scope.environment,
            "workflowId": "orders",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("running execution view");
    view.definition = Arc::new(WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "orders".into(),
            ..Workflow::default()
        },
        Vec::new(),
    ));
    view.metadata.execution = view.execution.clone();
    view.metadata.scope = scope;
    view.metadata.now = Some(Utc::now());
    view.pins.deployment = Some(pin);
    view
}

fn worker_hello(worker_id: &str, session_id: &str, build_id: &str) -> WorkerHello {
    WorkerHello {
        worker_id: worker_id.into(),
        build_id: build_id.into(),
        deployment: Some("default".into()),
        worker_instance_id: format!("{worker_id}-instance"),
        session_id: session_id.into(),
        contract_digest: CONTRACT_DIGEST.into(),
        capabilities: BTreeSet::from([
            "stream-activation-v1".into(),
            "durable-worker-activation-v1".into(),
        ]),
        available_slots: 1,
        queues: BTreeSet::from(["default".into()]),
        protocol_min: 1,
        protocol_max: 1,
        operator_manifests: vec![json!({
            "kind": "core.mapping",
            "name": "core.mapping",
            "version": "1.0.0",
            "packageId": "flektor",
            "packageVersion": "1.0.0",
            "inputSchema": {},
            "outputSchema": {},
            "schemaVersion": "1.0.0",
        })],
        workflow_manifests: vec![json!({
            "id": "orders",
            "version": "1.0.0",
            "manifestDigest": format!("sha256:{}", "d".repeat(64)),
        })],
        ports: BTreeSet::new(),
        draining: false,
        reconnect_manifest: Vec::new(),
    }
}

async fn receive_activation(worker: &mut ActivationWorker, phase: &str) -> Activation {
    timeout(Duration::from_secs(10), async {
        loop {
            match worker
                .receive()
                .await
                .expect("receive worker stream event")
                .expect("worker stream remains open")
            {
                ActivationWorkerEvent::Activation(activation) => return activation,
                ActivationWorkerEvent::FlowControl(_) | ActivationWorkerEvent::Receipt(_) => {}
                ActivationWorkerEvent::Cancel { .. } => panic!("unexpected activation cancel"),
                ActivationWorkerEvent::CredentialRenewal { .. } => {
                    panic!("static worker did not opt into credential renewal")
                }
            }
        }
    })
    .await
    .expect(phase)
}

fn activation_result(activation: &Activation) -> GraphNodeResult {
    let task: GraphNodeTask =
        serde_json::from_slice(&activation.task).expect("activation contains graph task");
    GraphNodeResult {
        kind: GRAPH_NODE_CONTRACT_KIND.into(),
        workflow_id: task.workflow_id,
        execution_id: task.execution_id,
        run_id: task.run_id,
        node_id: task.node_id,
        node_digest: task.node_digest,
        operation: task.operation,
        activation_id: activation.activation_id.clone(),
        fence: activation.fence,
        attempt: task.attempt,
        output: Some(json!({"acceptedByBuild": "build-a", "completed": true})),
        error: None,
    }
}

async fn acknowledge_activation(
    worker: &ActivationWorker,
    hello: &WorkerHello,
    activation: &Activation,
) {
    let lease_token = activation.lease_token.clone();
    worker
        .send(WorkerActivationCommand::Receipt(ActivationReceipt {
            activation_id: activation.activation_id.clone(),
            session_id: hello.session_id.clone(),
            lease_token: lease_token.clone(),
            fence: activation.fence,
            accepted: true,
            error: None,
        }))
        .await
        .expect("accept worker activation");
    worker
        .send(WorkerActivationCommand::Completion(ActivationCompletion {
            activation_id: activation.activation_id.clone(),
            session_id: hello.session_id.clone(),
            lease_token,
            fence: activation.fence,
            outcome: ActivationOutcome::Succeeded(
                serde_json::to_vec(&activation_result(activation)).expect("serialize graph result"),
            ),
        }))
        .await
        .expect("complete worker activation");
}

fn graph_activation_request() -> (GraphNodeActivationRequest, RolloutDecision) {
    let scope = ProductScope::new("host-worker-recovery", "orders", "production").expect("scope");
    let deployment = DeploymentId::new(scope, "default").expect("deployment");
    let manifest_digest = format!("sha256:{}", "d".repeat(64));
    let task = GraphNodeTask {
        kind: GRAPH_NODE_CONTRACT_KIND.into(),
        workflow_id: "orders".into(),
        workflow_version: "1.0.0".into(),
        workflow_digest: manifest_digest,
        execution_id: "orders-long-running-1".into(),
        run_id: "run-0".into(),
        node_id: "remote-step".into(),
        node_digest: format!("sha256:{}", "e".repeat(64)),
        operation: "core.mapping".into(),
        input: json!({"orderId": "order-1"}),
        attempt: 1,
        deadline_at: None,
        required_capabilities: BTreeSet::new(),
    };
    let dispatch = NodeDispatch {
        mode: NodeDispatchMode::Remote,
        capabilities: BTreeSet::new(),
    };
    let request = GraphNodeActivationRequest::from_dispatch(task, Some(&dispatch), None)
        .expect("build remote Graph activation");
    let pin = RolloutDecision {
        deployment,
        build_id: "build-a".into(),
        policy_revision: 1,
        bucket: 0,
    };
    (request, pin)
}

#[tokio::test]
async fn a_to_b_host_restart_reclaims_the_pinned_activation_without_changing_its_result() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Host/worker recovery: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP Host/worker recovery: Docker is unavailable");
        return;
    }

    // Arrange
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = postgres.get_host().await.expect("PostgreSQL host");
    let port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Standard
                .modules()
                .with(PostgresModule::Deployments)
                .with(PostgresModule::Visibility),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("configure PostgreSQL TLS");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL storage");
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL migrations");
    let context = NodeContext::new();
    let scope = ProductScope::new("host-worker-recovery", "orders", "production").expect("scope");
    let membership = PostgresMembership::new(
        storage.clone(),
        EngineMembershipConfig {
            lease_ms: 60_000,
            ..EngineMembershipConfig::default()
        },
    )
    .expect("configure engine membership");
    let host_a_identity = register_engine(&membership, &context, "host-a", "boot-1").await;
    let host_b_identity = register_engine(&membership, &context, "host-b", "boot-1").await;
    let deployment_registry =
        PostgresDeploymentRegistry::new(storage.clone()).expect("selected schema module");
    let deployment = DeploymentId::new(scope.clone(), "default").expect("deployment");
    let host_a = start_worker_host(&storage, &scope, &host_a_identity).await;
    let host_b = start_worker_host(&storage, &scope, &host_b_identity).await;
    let hello_a = worker_hello("worker-a", "session-a", "build-a");
    let mut worker_a = ActivationWorker::connect(
        FlektorConnection::new(
            format!("http://{}", host_a.0),
            Scope::new(
                &scope.organization_id,
                &scope.project_id,
                &scope.environment,
            ),
        )
        .expect("Host A connection"),
        hello_a.clone(),
        Duration::from_secs(5),
    )
    .await
    .expect("connect original worker to Host A");
    let registered = deployment_registry
        .list_builds(&context, &scope, 10)
        .await
        .expect("read registered build")
        .into_iter()
        .find(|build| build.build_id == "build-a")
        .expect("worker handshake registered build A");
    assert_eq!(registered.state, BuildState::Ready);
    assert_eq!(registered.connected_workers, 1);
    let (request, pin) = graph_activation_request();
    let execution = ExecutionRef::new("orders-long-running-1", "run-0").expect("execution");
    let run_context = execution_context(&scope, &execution);
    let visibility_indexer =
        PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
            .expect("configure visibility indexer");
    visibility_indexer
        .set_scope_enabled(&scope, true, Utc::now())
        .await
        .expect("enable execution visibility");
    storage
        .start(
            &run_context,
            StartRequest::new(
                visible_execution_view(execution.clone(), scope.clone(), pin.clone()),
                Vec::new(),
            ),
        )
        .await
        .expect("start long-running execution pinned to build A");
    visibility_indexer
        .process_batch(&scope, "host-worker-recovery-indexer", Utc::now(), 10)
        .await
        .expect("index the running execution");
    let visibility_query =
        PostgresVisibilityQuery::new(storage.clone(), VisibilityCursorKeys::new([7; 32], None))
            .expect("selected schema module");
    let visible_before_loss = visibility_query
        .query(
            &scope,
            VisibilityQuery {
                filter: VisibilityFilter {
                    workflow_ids: vec!["orders".into()],
                    ..VisibilityFilter::default()
                },
                order: VisibilityOrder::default(),
                page_size: 10,
                cursor: None,
            },
        )
        .await
        .expect("query running execution before worker loss");
    let journal_rows_before_loss: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_events
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count journal rows before worker loss");
    let original_activation_id = request.activation_id.clone();
    let origin = GraphNodeActivationBroker::new(Arc::clone(&host_a.1));

    // Act
    let first_request = request.clone();
    let first_pin = pin.clone();
    let original_call = tokio::spawn(async move {
        origin
            .activate_with_deployment_pin(first_request, Some(first_pin))
            .await
    });
    let first_activation =
        receive_activation(&mut worker_a, "Host A delivers the original activation").await;
    worker_a
        .send(WorkerActivationCommand::Receipt(ActivationReceipt {
            activation_id: first_activation.activation_id.clone(),
            session_id: hello_a.session_id.clone(),
            lease_token: first_activation.lease_token.clone(),
            fence: first_activation.fence,
            accepted: true,
            error: None,
        }))
        .await
        .expect("accept original lease");
    let draining = deployment_registry
        .set_build_state(
            &context,
            &SetBuildStateRequest {
                deployment: deployment.clone(),
                build_id: "build-a".into(),
                state: BuildState::Draining,
                expected_revision: registered.revision,
                command_id: "build-a-draining".into(),
            },
            &host_a_identity,
        )
        .await
        .expect("drain build A while its assigned lease remains active");
    assert_eq!(draining.state, BuildState::Draining);
    worker_a.close();
    PostgresPlacement::new(storage.clone())
        .expect("selected schema module")
        .scan_stale(&context, Utc::now(), Duration::ZERO)
        .await
        .expect("mark the disconnected worker stale");
    let builds_without_worker = timeout(Duration::from_secs(5), async {
        loop {
            let builds = deployment_registry
                .list_builds(&context, &scope, 10)
                .await
                .expect("read deployment worker health");
            if builds
                .iter()
                .find(|build| build.build_id == "build-a")
                .is_some_and(|build| build.connected_workers == 0)
            {
                return builds;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("worker loss becomes visible as zero connected capacity");
    let visible_during_loss = visibility_query
        .query(
            &scope,
            VisibilityQuery {
                filter: VisibilityFilter {
                    workflow_ids: vec!["orders".into()],
                    ..VisibilityFilter::default()
                },
                order: VisibilityOrder::default(),
                page_size: 10,
                cursor: None,
            },
        )
        .await
        .expect("query running execution after worker loss");
    let journal_rows_during_loss: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_events
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count journal rows during worker loss");
    sqlx::query(
        "UPDATE flektor_durable_activations
         SET lease_expires_at = clock_timestamp() - INTERVAL '1 second'
         WHERE activation_id = $1",
    )
    .bind(&original_activation_id)
    .execute(storage.pool())
    .await
    .expect("expire the disconnected worker lease");
    host_a.2.abort();
    let _ = host_a.2.await;

    let host_a_restarted_identity =
        register_engine(&membership, &context, "host-a", "boot-2").await;
    let restarted_host_a = start_worker_host(&storage, &scope, &host_a_restarted_identity).await;
    let restarted_graph = GraphNodeActivationBroker::new(Arc::clone(&restarted_host_a.1));
    let restarted_request = request.clone();
    let restarted_pin = pin.clone();
    let restarted_call = tokio::spawn(async move {
        restarted_graph
            .activate_with_deployment_pin(restarted_request, Some(restarted_pin))
            .await
    });
    let hello_b = worker_hello("worker-a-replacement", "session-a-replacement", "build-a");
    let mut worker_b = ActivationWorker::connect(
        FlektorConnection::new(
            format!("http://{}", host_b.0),
            Scope::new(
                &scope.organization_id,
                &scope.project_id,
                &scope.environment,
            ),
        )
        .expect("Host B connection"),
        hello_b.clone(),
        Duration::from_secs(5),
    )
    .await
    .expect("connect exact replacement to Host B");
    let replacement_graph = GraphNodeActivationBroker::new(Arc::clone(&host_b.1));
    let replacement_request = request.clone();
    let replacement_pin = pin.clone();
    let replacement_call = tokio::spawn(async move {
        replacement_graph
            .activate_with_deployment_pin(replacement_request, Some(replacement_pin))
            .await
    });
    let replacement_activation =
        receive_activation(&mut worker_b, "Host B reclaims the expired activation").await;
    let stale_result = activation_result(&first_activation);
    let authority =
        PostgresDurableActivationStore::new(storage.clone()).expect("selected schema module");
    let stale_completion = authority
        .complete(ActivationCompletion {
            activation_id: first_activation.activation_id.clone(),
            session_id: hello_a.session_id,
            lease_token: first_activation.lease_token,
            fence: first_activation.fence,
            outcome: ActivationOutcome::Succeeded(
                serde_json::to_vec(&stale_result).expect("serialize stale graph result"),
            ),
        })
        .await;
    acknowledge_activation(&worker_b, &hello_b, &replacement_activation).await;
    let replacement_result = match timeout(Duration::from_secs(10), replacement_call).await {
        Ok(result) => result
            .expect("replacement Host activation task")
            .expect("replacement Host activation result"),
        Err(_) => {
            let status = authority
                .activation_status(&original_activation_id)
                .await
                .expect("read activation status after replacement timed out");
            panic!("replacement Host did not finish the activation: {status:?}");
        }
    };
    let restarted_result = match timeout(Duration::from_secs(10), restarted_call).await {
        Ok(result) => result
            .expect("restarted Host activation task")
            .expect("restarted Host activation result"),
        Err(_) => {
            let status = authority
                .activation_status(&original_activation_id)
                .await
                .expect("read activation status after replacement completed");
            panic!("restarted Host did not observe terminal activation status: {status:?}");
        }
    };
    let original_result = timeout(Duration::from_secs(10), original_call)
        .await
        .expect("original Host A observes shared terminal result")
        .expect("original Host A activation task")
        .expect("original Host A activation result");
    worker_b.close();
    restarted_host_a.2.abort();
    host_b.2.abort();
    let _ = restarted_host_a.2.await;
    let _ = host_b.2.await;
    let persisted = sqlx::query(
        "SELECT delivery_attempt, fence, record_json FROM flektor_durable_activations
         WHERE activation_id = $1",
    )
    .bind(&original_activation_id)
    .fetch_one(storage.pool())
    .await
    .expect("read recovered activation record");
    let attempt: i64 = persisted
        .try_get("delivery_attempt")
        .expect("delivery attempt");
    let fence: i64 = persisted.try_get("fence").expect("activation fence");
    let record: Value = persisted.try_get("record_json").expect("activation record");

    // Assert
    assert_eq!(replacement_activation.activation_id, original_activation_id);
    assert_eq!(replacement_activation.delivery_attempt, 2);
    assert!(replacement_activation.fence > first_activation.fence);
    assert!(matches!(
        stale_completion,
        Err(DurableActivationError::StaleSession { .. })
            | Err(DurableActivationError::StaleFence { .. })
    ));
    assert_eq!(restarted_result.result, replacement_result.result);
    assert_eq!(original_result.result, replacement_result.result);
    assert_eq!(restarted_result.result.fence, replacement_activation.fence);
    assert_eq!(restarted_result.result.workflow_id, "orders");
    assert_eq!(
        restarted_result.result.node_digest,
        format!("sha256:{}", "e".repeat(64))
    );
    assert_eq!(attempt, 2);
    assert_eq!(
        fence,
        i64::try_from(replacement_activation.fence).expect("fence fits SQL")
    );
    assert_eq!(record["intent"]["deploymentPin"]["buildId"], "build-a");
    let persisted_task: Vec<u8> = serde_json::from_value(record["intent"]["task"].clone())
        .expect("decode persisted activation task bytes");
    assert_eq!(
        serde_json::from_slice::<Value>(&persisted_task).expect("decode persisted graph task"),
        serde_json::to_value(&request.task).expect("encode expected graph task")
    );
    assert_eq!(
        record["terminalOutcome"]["succeeded"],
        json!(serde_json::to_vec(&replacement_result.result).expect("serialize terminal result"))
    );
    let visible_execution_before = visible_before_loss
        .executions
        .first()
        .expect("execution is visible before worker loss");
    let visible_execution_during = visible_during_loss
        .executions
        .first()
        .expect("execution remains visible during worker loss");
    assert_eq!(visible_execution_before.status, "running");
    assert_eq!(
        visible_execution_during.status,
        visible_execution_before.status
    );
    assert_eq!(
        visible_execution_during.revision,
        visible_execution_before.revision
    );
    assert_eq!(journal_rows_during_loss, journal_rows_before_loss);
    assert!(
        builds_without_worker
            .iter()
            .any(|build| build.build_id == "build-a" && build.connected_workers == 0)
    );
}
