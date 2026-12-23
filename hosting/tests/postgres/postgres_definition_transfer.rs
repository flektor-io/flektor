#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{
    ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    NORMALIZED_SCHEMA_VERSION,
};
use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_contracts::ports::{Effects, ExecutionJournalStore, StartRequest, TransitionDelta};
use flektor_host::storage_postgres_implementation::PostgresStorage;
use serde_json::{Value, json};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy};
use tokio::net::{TcpListener, TcpStream};
use tokio::spawn;
use tokio::task::yield_now;
use tokio::time::timeout;

use crate::postgres_terminal_wakeups::{connect, start_database};

/// Forwards connections to PostgreSQL and counts the bytes that the server sends.
struct ServerTraffic(Arc<AtomicUsize>);

impl ServerTraffic {
    async fn relay(dsn: &str) -> (Self, String) {
        let database = dsn
            .split(['@', '/'])
            .find(|part| part.contains(':') && !part.starts_with("postgres"))
            .expect("database address")
            .to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind relay");
        let relayed = dsn.replace(
            &database,
            &listener.local_addr().expect("relay address").to_string(),
        );
        let received = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&received);
        spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(&database).await.expect("reach database");
                let (mut client_read, mut client_write) = client.into_split();
                let (mut server_read, mut server_write) = server.into_split();
                spawn(async move { copy(&mut client_read, &mut server_write).await });
                let counter = Arc::clone(&counter);
                spawn(async move {
                    let mut buffer = vec![0; 64 * 1024];
                    while let Ok(length @ 1..) = server_read.read(&mut buffer).await {
                        counter.fetch_add(length, Ordering::SeqCst);
                        if client_write.write_all(&buffer[..length]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (Self(received), relayed)
    }

    fn take(&self) -> usize {
        self.0.swap(0, Ordering::SeqCst)
    }
}

/// One started execution with a large definition, read through a relay that counts bytes.
struct StoredDefinition {
    _container: ContainerAsync<Postgres>,
    traffic: ServerTraffic,
    direct: PostgresStorage,
    storage: PostgresStorage,
    context: NodeContext,
    before: ExecutionView,
}

impl StoredDefinition {
    async fn start() -> Option<Self> {
        let (container, dsn) = start_database().await?;
        let (traffic, relayed) = ServerTraffic::relay(&dsn).await;
        let direct = connect(&dsn).await;
        let storage = connect(&relayed).await;
        let execution = ExecutionRef::new("transfer", "run-0").expect("execution");
        let snapshot = FeatureDecisionSnapshot::empty();
        let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": NORMALIZED_SCHEMA_VERSION,
            "execution": execution,
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": snapshot,
            "state": {},
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "definition_hash": format!("sha256:{}", "a".repeat(64)),
            "metadata": {
                "namespace": "orders",
                "environment": "staging",
                "workflowId": "transfer",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": snapshot
            }
        }))
        .expect("execution view");
        view.definition = Arc::new(Self::definition("ñ \"first\""));
        view.metadata.execution = execution.clone();
        view.metadata.scope = ProductScope::new("acme", "orders", "staging").expect("scope");
        view.metadata.now = Some(Utc::now());
        let mut context = NodeContext::new();
        context.execution.scope = view.metadata.scope.clone();
        context.execution.execution = execution;
        let before = direct
            .start(&context, StartRequest::new(view, Vec::new()))
            .await
            .expect("start execution")
            .view;
        Some(Self {
            _container: container,
            traffic,
            direct,
            storage,
            context,
            before,
        })
    }

    fn definition(label: &str) -> WorkflowDocument {
        let mut definition = WorkflowDocument::default();
        definition.workflow.id = "transfer".into();
        definition.workflow.sensitive_data = (0..2_000)
            .map(|index| format!("{label}.field-{index}"))
            .collect();
        definition
    }

    /// Replaces the stored definition and keeps its hash, as a repair of the database could.
    async fn store(&self, definition: &Value) {
        sqlx::query("UPDATE flektor_executions SET definition_json = $1")
            .bind(definition)
            .execute(self.direct.pool())
            .await
            .expect("replace the definition");
    }

    async fn load(&self) -> Result<Arc<WorkflowDocument>, CoreError> {
        self.storage
            .load(&self.context, &self.before.execution)
            .await
            .map(|view| view.expect("stored execution").definition)
    }

    async fn delivery(&self) -> Result<Arc<WorkflowDocument>, CoreError> {
        self.storage
            .load_delivery_view(&self.context, &self.before.execution)
            .await
            .map(|view| view.expect("stored execution").definition)
    }

    fn delta(before: &ExecutionView, transition_id: &str) -> TransitionDelta {
        let mut after = before.clone();
        after.revision += 1;
        after.metadata.now = Some(Utc::now());
        TransitionDelta::from_transition(
            before,
            &after,
            transition_id,
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("delta")
    }
}

#[tokio::test]
async fn a_known_definition_is_not_sent_again() {
    // Arrange
    let Some(stored) = StoredDefinition::start().await else {
        return;
    };
    let size = serde_json::to_vec(&*stored.before.definition)
        .expect("definition")
        .len();
    stored.traffic.take();

    // Act
    let first = stored.load().await.expect("first read");
    let first_bytes = stored.traffic.take();
    let second = stored.load().await.expect("second read");
    let second_bytes = stored.traffic.take();
    let delivery = stored.delivery().await.expect("delivery read");
    let delivery_bytes = stored.traffic.take();
    let delta = StoredDefinition::delta(&stored.before, "next");
    let commit = stored
        .storage
        .commit_delta(&stored.context, delta.clone(), Effects::default())
        .await
        .expect("commit");
    let repeated = stored
        .storage
        .commit_delta(&stored.context, delta, Effects::default())
        .await
        .expect("repeated commit");
    let commit_bytes = stored.traffic.take();

    // Assert
    for definition in [
        &first,
        &second,
        &delivery,
        &commit.view.definition,
        &repeated.view.definition,
    ] {
        assert_eq!(definition, &stored.before.definition);
    }
    assert!(first_bytes > size, "{first_bytes} {size}");
    for bytes in [second_bytes, delivery_bytes, commit_bytes] {
        assert!(bytes < size / 2, "{bytes} {size}");
    }
}

#[tokio::test]
async fn a_replaced_definition_is_read_even_when_its_hash_is_the_same() {
    // Arrange
    let Some(stored) = StoredDefinition::start().await else {
        return;
    };
    let first = Arc::clone(&stored.before.definition);
    let second = StoredDefinition::definition("second");
    stored.load().await.expect("warm the cache");

    for expected in [&second, &*first, &second] {
        // Act
        stored
            .store(&serde_json::to_value(expected).expect("definition"))
            .await;
        let loaded = stored.load().await.expect("load");
        let again = stored.load().await.expect("load again");
        let delivery = stored.delivery().await.expect("delivery");

        // Assert
        assert_eq!(&*loaded, expected);
        assert_eq!(&*again, expected);
        assert_eq!(&*delivery, expected);
    }
}

#[tokio::test]
async fn an_invalid_definition_is_an_error_while_others_are_known() {
    // Arrange
    let Some(stored) = StoredDefinition::start().await else {
        return;
    };
    stored.load().await.expect("warm the cache");

    for invalid in [json!(1), json!(0), json!("1"), json!([1]), json!(null)] {
        // Act
        stored.store(&invalid).await;
        let loaded = stored.load().await;
        let delivery = stored.delivery().await;

        // Assert
        assert!(loaded.is_err(), "{invalid}");
        assert!(delivery.is_err(), "{invalid}");
    }
}

#[tokio::test]
async fn definitions_beyond_the_cache_capacity_are_still_correct() {
    // Arrange
    let Some(stored) = StoredDefinition::start().await else {
        return;
    };

    for round in 0..2 {
        for index in 0..40 {
            let mut expected = WorkflowDocument::default();
            expected.workflow.id = format!("workflow-{index}");
            stored
                .store(&serde_json::to_value(&expected).expect("definition"))
                .await;
            sqlx::query(
                "UPDATE flektor_executions
                 SET view_json = jsonb_set(view_json, '{definition_hash}', to_jsonb($1::text))",
            )
            .bind(format!("sha256:{index:064}"))
            .execute(stored.direct.pool())
            .await
            .expect("replace the hash");

            // Act
            let loaded = stored.load().await.expect("load");

            // Assert
            assert_eq!(*loaded, expected, "round {round}");
        }
    }
}

#[tokio::test]
async fn a_commit_that_waited_uses_the_definition_that_was_committed_meanwhile() {
    // Arrange
    let Some(stored) = StoredDefinition::start().await else {
        return;
    };
    let second = StoredDefinition::definition("second");
    stored.load().await.expect("warm the cache");
    let mut holder = stored.direct.pool().begin().await.expect("begin holder");
    sqlx::query("UPDATE flektor_executions SET definition_json = $1")
        .bind(serde_json::to_value(&second).expect("definition"))
        .execute(&mut *holder)
        .await
        .expect("replace the definition without a commit");
    let (storage, context) = (stored.storage.clone(), stored.context.clone());
    let delta = StoredDefinition::delta(&stored.before, "waited");

    // Act
    let commit = spawn(async move {
        storage
            .commit_delta(&context, delta, Effects::default())
            .await
    });
    timeout(Duration::from_secs(10), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock')",
        )
        .fetch_one(stored.direct.pool())
        .await
        .expect("read lock waits")
        {
            yield_now().await;
        }
    })
    .await
    .expect("the commit waits for the execution row");
    holder.commit().await.expect("commit the definition");
    let committed = commit.await.expect("commit task").expect("commit");

    // Assert
    assert_eq!(*committed.view.definition, second);
}
