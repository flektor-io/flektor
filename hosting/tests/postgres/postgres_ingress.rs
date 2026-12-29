#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{collections::BTreeSet, process::Command, sync::Arc};

use chrono::{Duration, Utc};
use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_contracts::domain::{
    context::{DefinitionHash, ExecutionContext, ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
    node::{EventSubscription, NodeDefinition, Operation, SubscriptionKind, SubscriptionState},
    state::{ExecutionView, FeatureDecisionSnapshot},
    utils::Version,
    workflow::{
        DocumentHash, EventCatalog, EventSchema, SourceBinding, SourceBindingRecord,
        SourceBindingStatus, SourceBindingTarget, Workflow, WorkflowDocument, WorkflowStatus,
    },
};
use flektor_contracts::ports::{
    EventEnvelope, EventIngressRequest, EventIngressScope, EventWaitRequest, SourceIngressIdentity,
    StartRequest,
};
use flektor_contracts::ports::{
    ExecutionEventIngressStore, ExecutionJournalStore, ExecutionWorkflowRegistryStore,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};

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
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL ingress tests: set FLEKTOR_TEST_SERVICES=1 to run services");
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL ingress tests: Docker is unavailable");
        return None;
    }
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL test container");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(PostgresBase::Minimal.modules().with(PostgresModule::Events))
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL test storage");
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    Some((container, storage))
}

pub(crate) fn context(scope: &ProductScope, execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    let metadata = ExecutionContext {
        scope: scope.clone(),
        execution: execution.clone(),
        ..ExecutionContext::default()
    };
    context.execution = metadata;
    context
}

fn event_request(event_id: &str, payload: Value) -> EventIngressRequest {
    EventIngressRequest {
        scope: EventIngressScope {
            namespace: "test-project".into(),
            environment: "integration".into(),
        },
        event: EventEnvelope {
            event_type: "order.created".into(),
            event_id: event_id.into(),
            correlation_key: "order-7".into(),
            payload: serde_json::from_value(payload).expect("event object"),
            ..Default::default()
        },
        target_execution: None,
        target_node: None,
        source_identity: Some(SourceIngressIdentity {
            source_id: "source".into(),
            partition_key: "partition-a".into(),
            sequence: 1,
        }),
        event_catalog_digest: None,
    }
}

pub(crate) fn execution_view(execution: &ExecutionRef, scope: ProductScope) -> ExecutionView {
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
        "pending_invocations": {"wait": "wait-invocation"},
        "metadata": {
            "namespace": "test-project",
            "environment": "integration",
            "workflowId": "postgres-ingress",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view");
    view.definition = Arc::new(WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "postgres-ingress".into(),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "wait".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    ));
    view.definition_hash = DefinitionHash::new(
        DocumentHash::definition_hash(&view.definition).expect("definition hash"),
    )
    .expect("definition hash identifier");
    view.metadata.execution = view.execution.clone();
    view.metadata.scope = scope;
    view.metadata.now = Some(Utc::now());
    view
}

pub(crate) fn pending_order_wait() -> Value {
    serde_json::to_value([EventSubscription {
        node: "wait".into(),
        invocation_id: "wait-invocation".into(),
        kind: SubscriptionKind::event("order.created", "order-7"),
        registered_at: Utc::now(),
        expires_at: None,
        state: SubscriptionState::Pending,
        registration: json!({
            "waitId": "wait-1",
            "eventName": "order.created",
            "correlationKey": "order-7"
        }),
        requested_wake: None,
    }])
    .expect("subscription json")
}

#[tokio::test]
async fn postgres_event_ingress_deduplicates_identical_ids_and_rejects_changed_digest() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let context = NodeContext::new();
    let now = Utc::now();
    let request = event_request("event-duplicate", json!({"order": 7}));

    // Act
    let first = storage
        .persist_event_ingress(&context, request.clone(), now, now + Duration::hours(1))
        .await
        .expect("persist first delivery");
    let duplicate = storage
        .persist_event_ingress(&context, request.clone(), now, now + Duration::hours(1))
        .await
        .expect("deduplicate identical delivery");
    let conflict = storage
        .persist_event_ingress(
            &context,
            event_request("event-duplicate", json!({"order": 8})),
            now,
            now + Duration::hours(1),
        )
        .await;

    // Assert
    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert!(matches!(conflict, Err(CoreError::ExecutionConflict)));
}

#[tokio::test]
async fn event_catalog_validation_matches_the_indexed_event_and_digest() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("org-catalog", "test-project", "integration").expect("scope");
    let execution = ExecutionRef::new("postgres-event-catalog", "run-0").expect("execution");
    let context = context(&scope, &execution);
    let mut view = execution_view(&execution, scope);
    let mut catalog = EventCatalog::new("1");
    catalog
        .insert(
            "order.created",
            EventSchema::new(json!({
                "type": "object",
                "required": ["order"],
                "properties": {"order": {"type": "integer"}}
            }))
            .expect("event schema"),
        )
        .expect("event definition");
    let snapshot = catalog.snapshot().expect("event catalog snapshot");
    let catalog_digest = snapshot.digest.clone();
    Arc::make_mut(&mut view.definition).event_catalog = Some(snapshot);
    storage
        .start(&context, StartRequest::new(view, Vec::new()))
        .await
        .expect("start catalog execution");
    let mut valid_request = event_request("catalog-valid", json!({"order": 7}));
    valid_request.event_catalog_digest = Some(catalog_digest.clone());
    let mut invalid_request = event_request("catalog-invalid", json!({"order": "seven"}));
    invalid_request.event_catalog_digest = Some(catalog_digest);

    // Act
    let valid = storage
        .validate_event_ingress(&context, &valid_request)
        .await;
    let invalid = storage
        .validate_event_ingress(&context, &invalid_request)
        .await;

    // Assert
    assert!(valid.is_ok());
    assert!(matches!(invalid, Err(CoreError::InvalidCommand { .. })));
    storage.pool().close().await;
}

#[tokio::test]
async fn postgres_source_bindings_replace_by_revision_and_lookup_exact_revisions() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("org-ingress", "project-ingress", "integration").expect("scope");
    let binding = SourceBinding {
        scope: scope.clone(),
        binding_id: "orders".into(),
        source_kind: "kafka".into(),
        topic: "orders".into(),
        revision: 1,
        target: SourceBindingTarget::WorkflowTrigger {
            trigger_id: "new-order".into(),
        },
        enabled: true,
    };

    // Act
    let first = storage
        .register_source_binding(SourceBindingRecord::new(binding.clone()))
        .await
        .expect("register source binding");
    let duplicate = storage
        .register_source_binding(SourceBindingRecord::new(binding.clone()))
        .await
        .expect("retry identical binding registration");
    let updated_binding = SourceBinding {
        revision: 2,
        enabled: false,
        ..binding.clone()
    };
    storage
        .register_source_binding(SourceBindingRecord::new(updated_binding.clone()))
        .await
        .expect("replace binding at a newer revision");
    let old_revision = storage
        .lookup_source_binding(&binding.reference())
        .await
        .expect("lookup old revision");
    let current_revision = storage
        .lookup_source_binding(&updated_binding.reference())
        .await
        .expect("lookup current revision");

    // Assert
    assert_eq!(first, duplicate);
    assert!(old_revision.is_none());
    assert_eq!(
        current_revision.expect("current record").binding,
        updated_binding
    );
}

#[tokio::test]
async fn postgres_source_binding_status_uses_revision_cas_and_retains_retirement() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope =
        ProductScope::new("org-binding-status", "project-binding-status", "test").expect("scope");
    let binding = SourceBinding {
        scope,
        binding_id: "orders".into(),
        source_kind: "http".into(),
        topic: "orders".into(),
        revision: 1,
        target: SourceBindingTarget::WorkflowTrigger {
            trigger_id: "new-order".into(),
        },
        enabled: true,
    };
    storage
        .register_source_binding(SourceBindingRecord::new(binding.clone()))
        .await
        .expect("register source binding");

    // Act
    let disabled = storage
        .set_source_binding_status(&binding.reference(), SourceBindingStatus::Disabled)
        .await
        .expect("disable source binding");
    let stale = storage
        .set_source_binding_status(&binding.reference(), SourceBindingStatus::Retired)
        .await;
    let retired = storage
        .set_source_binding_status(&disabled.binding.reference(), SourceBindingStatus::Retired)
        .await
        .expect("retire source binding");
    let loaded = storage
        .lookup_source_binding(&retired.binding.reference())
        .await
        .expect("lookup retired binding")
        .expect("retired binding");

    // Assert
    assert_eq!(disabled.binding.revision, 2);
    assert_eq!(disabled.status(), SourceBindingStatus::Disabled);
    assert_eq!(stale, Err(CoreError::ExecutionConflict));
    assert_eq!(retired.binding.revision, 3);
    assert_eq!(loaded.status(), SourceBindingStatus::Retired);
}

#[tokio::test]
async fn postgres_views_of_one_definition_share_the_parsed_document() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("org-cache", "project-cache", "integration").expect("scope");
    let first = ExecutionRef::new("postgres-definition-a", "run-0").expect("execution");
    let second = ExecutionRef::new("postgres-definition-b", "run-0").expect("execution");
    let legacy = ExecutionRef::new("postgres-definition-legacy", "run-0").expect("execution");
    let legacy_same = ExecutionRef::new("postgres-definition-same", "run-0").expect("execution");
    let expected = execution_view(&first, scope.clone()).definition;
    let mut legacy_expected = Arc::clone(&expected);
    Arc::make_mut(&mut legacy_expected).workflow.sensitive_data = vec!["legacy".into()];
    for execution in [&first, &second, &legacy, &legacy_same] {
        let mut view = execution_view(execution, scope.clone());
        if execution == &legacy {
            view.definition = Arc::clone(&legacy_expected);
        }
        if execution == &legacy || execution == &legacy_same {
            view.definition_hash = DefinitionHash::legacy_empty();
        }
        storage
            .start(
                &context(&scope, execution),
                StartRequest::new(view, Vec::new()),
            )
            .await
            .expect("start execution");
    }
    // Act
    let mut loaded = Vec::new();
    for execution in [&first, &second, &legacy, &legacy, &legacy_same] {
        loaded.push(
            storage
                .load(&context(&scope, execution), execution)
                .await
                .expect("load execution")
                .expect("stored execution"),
        );
    }

    // Assert
    assert!(Arc::ptr_eq(&loaded[0].definition, &loaded[1].definition));
    assert!(!Arc::ptr_eq(&loaded[2].definition, &loaded[3].definition));
    assert!(Arc::ptr_eq(&loaded[0].definition, &loaded[4].definition));
    for (index, view) in loaded.iter().enumerate() {
        let expected = match index {
            2 | 3 => &legacy_expected,
            _ => &expected,
        };
        assert_eq!(&view.definition, expected);
    }
}

#[tokio::test]
async fn postgres_event_wait_registration_wakes_from_a_buffered_event() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("org-wait", "project-wait", "integration").expect("scope");
    let execution = ExecutionRef::new("postgres-event-wait", "run-0").expect("execution");
    let context = context(&scope, &execution);
    let mut view = execution_view(&execution, scope.clone());
    view.state
        .insert("subscriptions".into(), pending_order_wait());
    storage
        .start(&context, StartRequest::new(view, Vec::new()))
        .await
        .expect("start event-wait execution");
    let now = Utc::now();
    storage
        .persist_event_ingress(
            &context,
            event_request("event-before-wait", json!({"order": 7})),
            now,
            now + Duration::hours(1),
        )
        .await
        .expect("buffer event before registering the wait");
    let wait = EventWaitRequest {
        execution,
        invocation_id: "wait-invocation".into(),
        node_id: "wait".into(),
        node: NodeDefinition {
            id: "wait".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        },
        event_name: "order.created".into(),
        correlation_key: "order-7".into(),
        timeout: Duration::minutes(5).to_std().expect("timeout"),
        match_expression: None,
        payload: Default::default(),
    };

    // Act
    let wakes = storage
        .register_event_ingress_wait(&context, wait, "wait-1", now)
        .await
        .expect("register event wait");

    // Assert
    assert_eq!(wakes.len(), 1);
    assert_eq!(wakes[0].job.execution.execution_id, "postgres-event-wait");
}

#[tokio::test]
async fn events_wake_every_open_execution_and_no_terminal_one() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("org-event", "test-project", "integration").expect("scope");
    let statuses = [
        WorkflowStatus::Running,
        WorkflowStatus::Pausing,
        WorkflowStatus::Paused,
        WorkflowStatus::Compensating,
        WorkflowStatus::Compensated,
        WorkflowStatus::Succeeded,
        WorkflowStatus::Failed,
        WorkflowStatus::Cancelled,
        WorkflowStatus::ShortCircuited,
    ];
    for status in statuses {
        let execution = ExecutionRef::new(status.as_str(), "run-0").expect("execution");
        let mut view = execution_view(&execution, scope.clone());
        view.state
            .insert("subscriptions".into(), pending_order_wait());
        view.status = status;
        storage
            .start(
                &context(&scope, &execution),
                StartRequest::new(view, Vec::new()),
            )
            .await
            .expect("start execution");
    }
    let now = Utc::now();

    // Act
    let plan = storage
        .persist_event_ingress(
            &NodeContext::new(),
            event_request("event-terminal", json!({"order": 7})),
            now,
            now + Duration::hours(1),
        )
        .await
        .expect("persist event");

    // Assert
    let woken = plan
        .wakes
        .iter()
        .map(|wake| wake.job.execution.execution_id.as_str())
        .collect::<BTreeSet<_>>();
    let open = statuses
        .into_iter()
        .filter(|status| !status.is_terminal())
        .map(WorkflowStatus::as_str)
        .collect::<BTreeSet<_>>();
    assert_eq!(woken, open);
}

#[tokio::test]
async fn events_reach_only_the_organization_that_published_them() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let mut contexts = Vec::new();
    for organization in ["org-a", "org-b"] {
        let scope = ProductScope::new(organization, "test-project", "integration").expect("scope");
        let execution = ExecutionRef::new(organization, "run-0").expect("execution");
        let mut view = execution_view(&execution, scope.clone());
        view.state
            .insert("subscriptions".into(), pending_order_wait());
        let context = context(&scope, &execution);
        storage
            .start(&context, StartRequest::new(view, Vec::new()))
            .await
            .expect("start execution");
        contexts.push(context);
    }
    let now = Utc::now();
    let publish = |event_id: &str, event_type: &str, sequence: u64| {
        let mut request = event_request(event_id, json!({"order": 7}));
        request.event.event_type = event_type.into();
        request.event.scope =
            Some(ProductScope::new("org-a", "test-project", "integration").expect("scope"));
        if let Some(identity) = &mut request.source_identity {
            identity.sequence = sequence;
        }
        request
    };

    // Act
    let direct = storage
        .persist_event_ingress(
            &contexts[0],
            publish("direct", "order.created", 1),
            now,
            now + Duration::hours(1),
        )
        .await
        .expect("publish to a pending wait");
    storage
        .persist_event_ingress(
            &contexts[0],
            publish("buffered", "order.paid", 2),
            now,
            now + Duration::hours(1),
        )
        .await
        .expect("buffer an event without a wait");
    let mut buffered = Vec::new();
    for context in contexts.iter().rev() {
        buffered.push(
            storage
                .register_event_ingress_wait(
                    context,
                    EventWaitRequest {
                        execution: context.execution.execution.clone(),
                        invocation_id: "paid-invocation".into(),
                        node_id: "wait".into(),
                        node: NodeDefinition {
                            id: "wait".into(),
                            operation: Operation::Mapping,
                            ..NodeDefinition::default()
                        },
                        event_name: "order.paid".into(),
                        correlation_key: "order-7".into(),
                        timeout: Duration::minutes(5).to_std().expect("timeout"),
                        match_expression: None,
                        payload: Default::default(),
                    },
                    "paid-wait",
                    now,
                )
                .await
                .expect("register event wait")
                .len(),
        );
    }

    // Assert
    let woken = direct
        .wakes
        .iter()
        .map(|wake| wake.job.execution.execution_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(woken, ["org-a"]);
    assert_eq!(buffered, [0, 1]);
}

#[tokio::test]
async fn each_organization_deduplicates_its_own_events() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let now = Utc::now();
    let expires_at = now + Duration::hours(1);
    let publish = |organization: Option<&str>, order: u64| {
        let mut request = event_request("event-shared", json!({"order": order}));
        request.event.scope = organization.map(|organization| {
            ProductScope::new(organization, "test-project", "integration").expect("scope")
        });
        let storage = storage.clone();
        async move {
            storage
                .persist_event_ingress(&NodeContext::new(), request, now, expires_at)
                .await
        }
    };

    // Act
    let mut first = Vec::new();
    let mut repeated = Vec::new();
    for (organization, order) in [(Some("org-a"), 1), (Some("org-b"), 2), (None, 3)] {
        first.push(publish(organization, order).await.expect("first").duplicate);
        repeated.push(
            publish(organization, order)
                .await
                .expect("repeat")
                .duplicate,
        );
    }
    let changed = publish(Some("org-b"), 1).await;

    // Assert
    assert_eq!(first, [false; 3]);
    assert_eq!(repeated, [true; 3]);
    assert!(matches!(changed, Err(CoreError::ExecutionConflict)));
}

#[tokio::test]
async fn expiry_keeps_the_wakes_of_a_live_event_with_the_same_id() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let now = Utc::now();
    let later = now + Duration::minutes(2);
    let mut delivered = Vec::new();
    for (organization, lifetime) in [
        ("org-a", Duration::minutes(1)),
        ("org-b", Duration::hours(1)),
    ] {
        let scope = ProductScope::new(organization, "test-project", "integration").expect("scope");
        let execution = ExecutionRef::new(organization, "run-0").expect("execution");
        let mut view = execution_view(&execution, scope.clone());
        view.state
            .insert("subscriptions".into(), pending_order_wait());
        let context = context(&scope, &execution);
        storage
            .start(&context, StartRequest::new(view, Vec::new()))
            .await
            .expect("start execution");
        let mut request = event_request("event-shared", json!({"order": 7}));
        request.event.scope = Some(scope);
        let plan = storage
            .persist_event_ingress(&context, request, now, now + lifetime)
            .await
            .expect("publish event");
        for wake in plan.wakes {
            storage
                .settle_event_ingress_wake(&context, &wake.delivery_id)
                .await
                .expect("settle wake");
            delivered.push(wake.delivery_id);
        }
    }

    // Act
    let expired = storage
        .expire_event_ingress(&NodeContext::new(), later)
        .await
        .expect("expire events");

    // Assert
    let kept: Vec<String> =
        sqlx::query_scalar("SELECT delivery_id FROM flektor_event_ingress_wakes")
            .fetch_all(storage.pool())
            .await
            .expect("read wakes");
    assert_eq!(delivered.len(), 2);
    assert_eq!(expired, 1);
    assert_eq!(kept, delivered[1..]);
}

#[tokio::test]
async fn event_ingress_catalog_and_buffer_queries_have_scoped_indexes() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };

    // Act
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT indexname FROM pg_indexes
         WHERE schemaname = current_schema()
           AND indexname IN (
             'flektor_executions_event_catalog_scope_idx',
             'flektor_executions_event_catalog_events_gin_idx',
             'flektor_event_ingress_buffer_match_idx'
           )",
    )
    .fetch_all(storage.pool())
    .await
    .expect("read event ingress index catalog");

    // Assert
    assert_eq!(indexes.len(), 3);
    storage.pool().close().await;
}
