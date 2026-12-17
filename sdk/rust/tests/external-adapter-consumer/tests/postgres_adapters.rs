//! Run the provider's real-service adapter suites from a separate consumer crate.

use std::{sync::Arc, time::Duration};

use flektor_sdk::{
    Flektor, MessageOptions, Scope,
    adapters::promise::{DurablePromisePort, ExecutionRef, ProductScope, PromiseRef},
    client::{ExecutionRef as SdkExecutionRef, PromiseRef as SdkPromiseRef, QueryOptions},
    host::{AdapterBundle, HostComposition},
    testing::conformance::assert_durable_promise_conformance,
};
use serde_json::json;

#[path = "../../../../../hosting/tests/postgres/postgres_blob_refs.rs"]
mod postgres_blob_refs;
#[path = "../../../../../hosting/tests/postgres/postgres_conformance.rs"]
mod postgres_conformance;
#[path = "../../../../../hosting/tests/postgres/postgres_entities.rs"]
mod postgres_entities;
#[path = "../../../../../hosting/tests/postgres/postgres_failures.rs"]
mod postgres_failures;
#[path = "../../../../../hosting/tests/postgres/postgres_human_tasks.rs"]
mod postgres_human_tasks;
#[path = "../../../../../hosting/tests/postgres/postgres_ingress.rs"]
mod postgres_ingress;
#[path = "../../../../../hosting/tests/postgres/postgres_locks.rs"]
mod postgres_locks;
#[path = "../../../../../hosting/tests/postgres/postgres_promises.rs"]
mod postgres_promises;
#[path = "../../../../../hosting/tests/postgres/postgres_scheduling.rs"]
mod postgres_scheduling;
#[path = "../../../../../hosting/tests/postgres/postgres_visibility.rs"]
mod postgres_visibility;
#[path = "../../../../../hosting/tests/postgres/postgres_vqueue.rs"]
mod postgres_vqueue;

#[tokio::test]
async fn external_consumer_runs_the_public_durable_promise_conformance_kit() {
    // Arrange
    let Some((_container, storage, promises)) = postgres_promises::start_store().await else {
        return;
    };
    let scope =
        ProductScope::new("external-promise-conformance", "project", "test").expect("scope");
    let execution = ExecutionRef::new("external-promise-conformance", "run-0").expect("execution");
    let context = postgres_promises::context(&scope, &execution, "owner-invocation");
    postgres_promises::insert_execution(&storage, &scope, &execution).await;
    let promise = PromiseRef::new(execution, "conformance-resolved").expect("promise reference");

    // Act
    assert_durable_promise_conformance(&promises, &context).await;

    // Assert
    assert!(
        promises
            .peek(&context, &promise)
            .await
            .expect("peek conformance promise")
            .is_some()
    );
}

#[tokio::test]
async fn consumer_promise_provider_settles_through_the_authenticated_host_rpc() {
    // Arrange
    let Some((_container, storage, promises)) = postgres_promises::start_store().await else {
        return;
    };
    let scope = ProductScope::new("test-org", "default", "default").expect("scope");
    let execution = ExecutionRef::new("external-rpc-promise", "run-0").expect("execution");
    let context = postgres_promises::context(&scope, &execution, "promise-owner");
    postgres_promises::insert_execution(&storage, &scope, &execution).await;
    let promise = PromiseRef::new(execution.clone(), "external-callback").expect("promise");
    let (_, token) = promises
        .create(&context, promise, Some(Duration::from_secs(3600)))
        .await
        .expect("create callback promise");
    let token = token
        .expect("new promise returns its callback token")
        .as_str()
        .to_owned();
    let provider: Arc<dyn DurablePromisePort> = Arc::new(promises);
    let composition = HostComposition::stateless()
        .with_extensions(AdapterBundle::new().port("promises", provider))
        .expect("install external promise provider");
    let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .composition(composition)
        .build()
        .await
        .expect("start authenticated Host");
    let message_options = || {
        let mut options = MessageOptions::default();
        options.idempotency_key = Some("external-provider-callback".into());
        options.deadline = Some(Duration::from_secs(5));
        options
    };

    // Act
    let first = host
        .events()
        .promises()
        .resolve(&token, &json!({"accepted": true}), message_options())
        .await
        .expect("settle through ControlService");
    let duplicate = host
        .events()
        .promises()
        .resolve(&token, &json!({"accepted": true}), message_options())
        .await
        .expect("repeat callback through ControlService");
    let conflict = host
        .events()
        .promises()
        .resolve(
            &token,
            &json!({"accepted": false}),
            message_options(),
        )
        .await;
    let view = host
        .events()
        .promises()
        .get(
            &serde_json::from_value::<SdkPromiseRef>(json!({
                "execution": SdkExecutionRef::new("external-rpc-promise", "run-0"),
                "name": "external-callback",
            }))
            .expect("deserialize promise reference"),
            QueryOptions::default(),
        )
        .await
        .expect("read promise through ControlService");

    // Assert
    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert!(conflict.is_err());
    assert_eq!(view.value, Some(json!({"accepted": true})));
    host.close().await.expect("close managed Host");
}
