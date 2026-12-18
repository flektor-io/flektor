use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_core::application::operators::BuiltinOperators;
use flektor_core::application::plan::WorkflowCompiler;
use flektor_core::application::validate::ValidatedDocumentCache;
use flektor_host::host::HostBuilder;
use flektor_runtime::internal::EngineRuntimeConfig;
use flektor_sdk::host::{
    ADMIN_PERMISSION_NAMES, ADMIN_ROLE_NAMES, ADMIN_ROLE_PERMISSIONS, AdminRole,
    HOST_ADMIN_OPERATIONS,
};
use flektor_sdk::runtime::FlektorRuntime;
use serde_json::{Error, json};
use std::time::Duration;

fn document(workflow_id: &str) -> Result<WorkflowDocument, Error> {
    WorkflowDocument::from_json_str(
        &json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": workflow_id,
                "entry": ["start"],
                "event_schema": {"type": "object"}
            },
            "nodes": [{"id": "start", "operation": "mapping"}]
        })
        .to_string(),
    )
}

#[test]
fn admin_role_catalog_is_exported_from_the_public_host_surface() {
    // Arrange
    let tenant_operator = AdminRole::TenantOperator.permissions();

    // Act
    let catalog = (
        ADMIN_PERMISSION_NAMES,
        ADMIN_ROLE_NAMES,
        ADMIN_ROLE_PERMISSIONS,
        HOST_ADMIN_OPERATIONS,
    );

    // Assert
    assert_eq!(catalog.0.len(), 25);
    assert_eq!(
        catalog.1,
        [
            "workflow_user",
            "tenant_operator",
            "migration_operator",
            "host_administrator"
        ]
    );
    assert_eq!(tenant_operator.len(), 7);
    assert_eq!(catalog.2[1].1.len(), 7);
    assert_eq!(catalog.3.len(), 34);
}

#[tokio::test]
async fn two_hosts_in_one_process_show_the_process_scoped_cross_effect() {
    // Arrange
    let mut first = FlektorRuntime::from_host_with_runtime_config(
        HostBuilder::in_memory()
            .builtins_all()
            .build()
            .expect("first Host composition"),
        EngineRuntimeConfig::default(),
    )
    .expect("first runtime");
    let second_config = EngineRuntimeConfig {
        workflow_compiler_capacity: 1,
        validated_document_capacity: 1,
        ..EngineRuntimeConfig::default()
    };
    let mut second = FlektorRuntime::from_host_with_runtime_config(
        HostBuilder::in_memory()
            .builtins_all()
            .build()
            .expect("second Host composition"),
        second_config,
    )
    .expect("second runtime");
    first.serve().expect("start first Host");
    second
        .serve()
        .expect("start second Host with its cache limits");
    WorkflowCompiler::global().clear();
    ValidatedDocumentCache::global().clear();
    let operators = BuiltinOperators::with_builtins().expect("built-in operators");
    let first_document = document("first-cache-entry").expect("first workflow document");
    let second_document = document("second-cache-entry").expect("second workflow document");

    // Act
    for document in [first_document, second_document] {
        let validated = ValidatedDocumentCache::global()
            .get_or_validate(&document, &operators)
            .expect("valid workflow");
        WorkflowCompiler::global()
            .get_or_compile(&validated)
            .expect("compiled workflow");
    }
    let first_config_after_update = first.runtime_config().config().await;
    let second_config = second.runtime_config().config().await;
    let cache_stats = WorkflowCompiler::global().stats();
    let validation_stats = ValidatedDocumentCache::global().stats();
    first
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown first Host");
    second
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown second Host");

    // Assert
    assert_eq!(cache_stats.entries, 1);
    assert!(cache_stats.evictions >= 1);
    assert_eq!(validation_stats.entries, 1);
    assert!(validation_stats.evictions >= 1);
    assert_eq!(first_config_after_update.workflow_compiler_capacity, 64);
    assert_eq!(first_config_after_update.validated_document_capacity, 64);
    assert_eq!(second_config.workflow_compiler_capacity, 1);
    assert_eq!(second_config.validated_document_capacity, 1);
}
