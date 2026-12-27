use std::sync::Arc;
#[cfg(all(feature = "code", feature = "protocol"))]
use std::sync::Mutex as SyncMutex;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(all(feature = "code", feature = "protocol"))]
use std::time::Duration as TimeDuration;
#[cfg(all(feature = "code", feature = "protocol"))]
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use flektor_sdk::plugins::api::{CapabilityInvoker, OperatorError};
use serde_json::{Value, json};

use crate::adapters::plugin::CapabilityConnectorKey;
#[cfg(all(feature = "code", feature = "protocol"))]
use crate::code::runtime::{CodeContext, CodeError};
#[cfg(all(feature = "code", feature = "protocol"))]
use crate::code::{
    CodeCommand, CodeCommandBatch, CodeInvocationRequest, CodePayload, CodeProgress,
};
use crate::runtime::RemotePortBridgeConfig;
#[cfg(feature = "protocol")]
use crate::runtime::builder::RemoteAssetBridgeLifecycle;
use crate::runtime::builder::RuntimeBuilder;
use flektor_contracts::domain::context::ProductScope;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::node::{NodeDefinition, Operation};
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance, Workflow, WorkflowDocument,
    WorkflowProgram, WorkflowRegistration,
};
#[cfg(all(feature = "code", feature = "protocol"))]
use flektor_contracts::domain::{
    context::ExecutionContext, context::NodeContext, workflow::WorkflowStatus,
};
use flektor_contracts::port_bridge::{
    PORT_BRIDGE_CAPABILITY_ATOMIC_COMMIT_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_ATOMIC_JOURNAL_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FENCING_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FINGERPRINT_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_RENEWAL_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_SCOPE_V1, PORT_BRIDGE_CAPABILITY_IDEMPOTENT_COMMIT_V1,
    PORT_BRIDGE_CAPABILITY_LEASES_V1, PORT_BRIDGE_CAPABILITY_OUTBOX_V1,
    PORT_BRIDGE_CAPABILITY_QUEUE_ACK_V1, PORT_BRIDGE_CAPABILITY_QUEUE_DELIVERY_V1,
    PORT_BRIDGE_CAPABILITY_QUEUE_REDELIVERY_V1, PORT_BRIDGE_CAPABILITY_REPLAY_V1, PortBridgeHealth,
    PortBridgeRequest, PortBridgeTransport,
};
#[cfg(feature = "protocol")]
use flektor_contracts::ports::ResourceLifecycle;
use flektor_contracts::ports::{AUDIT_APPEND_CAPABILITY, AUDIT_QUERY_CAPABILITY};
#[cfg(all(feature = "code", feature = "protocol"))]
use flektor_contracts::ports::{
    ActivationIntent, ActivationOutcome, WorkerActivationPort, WorkerActivationResult,
};
#[cfg(all(feature = "code", feature = "protocol"))]
use flektor_core::engine_api::service::Command;
use flektor_host::CapabilityBinding;
#[cfg(all(feature = "code", feature = "protocol"))]
use flektor_host::code::host;
#[cfg(all(feature = "code", feature = "protocol"))]
use flektor_host::code::host::{CodeWorkerAdapter, CodeWorkerRegistry, CodeWorkflowDefinition};
use flektor_host::host::diagnostics::HostDiagnosticCode;
use flektor_runtime::composition::internal::EngineRuntimeConfig;
#[cfg(all(feature = "code", feature = "protocol"))]
use flektor_runtime::internal::StartOptions;
#[cfg(all(feature = "code", feature = "protocol"))]
use flektor_runtime::local::settle::Settle;
#[cfg(feature = "protocol")]
use std::time::Duration;
struct CapabilityProvider;

#[async_trait]
impl CapabilityInvoker for CapabilityProvider {
    async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
        Ok(Value::Null)
    }
}

struct TestPortBridge {
    capabilities: Vec<String>,
    healthy: Arc<AtomicBool>,
}

#[async_trait]
impl PortBridgeTransport for TestPortBridge {
    async fn invoke(&self, _request: PortBridgeRequest) -> Result<Value, CoreError> {
        Ok(json!(null))
    }

    async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
        Ok(self.capabilities.clone())
    }

    async fn capabilities_detailed(&self) -> Result<Vec<String>, CoreError> {
        Ok(self.capabilities.clone())
    }

    async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
        let healthy = self.healthy.load(Ordering::Acquire);
        Ok(PortBridgeHealth {
            ok: healthy,
            status: if healthy { "SERVING" } else { "NOT_SERVING" }.into(),
            reason: None,
        })
    }
}

#[cfg(feature = "protocol")]
struct AssetLifecycleBridge {
    healthy: AtomicBool,
    closed: AtomicBool,
}

#[cfg(feature = "protocol")]
#[async_trait]
impl PortBridgeTransport for AssetLifecycleBridge {
    async fn invoke(&self, _request: PortBridgeRequest) -> Result<Value, CoreError> {
        Ok(json!(null))
    }

    async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
        Ok(vec!["assetResolverPort".into()])
    }

    async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
        Ok(PortBridgeHealth {
            ok: self.healthy.load(Ordering::Acquire),
            status: "test".into(),
            reason: None,
        })
    }

    async fn close(&self) -> Result<(), CoreError> {
        self.closed.store(true, Ordering::Release);
        Ok(())
    }
}

#[cfg(feature = "protocol")]
#[tokio::test]
async fn remote_asset_bridge_reports_health_and_closes() {
    let transport = Arc::new(AssetLifecycleBridge {
        healthy: AtomicBool::new(true),
        closed: AtomicBool::new(false),
    });
    let lifecycle = RemoteAssetBridgeLifecycle {
        transport: transport.clone(),
    };
    assert!(lifecycle.health().await.is_ok());
    transport.healthy.store(false, Ordering::Release);
    assert!(lifecycle.health().await.is_err());
    assert!(lifecycle.shutdown(Duration::from_secs(1)).await.is_ok());
    assert!(transport.closed.load(Ordering::Acquire));
}

fn complete_bridge_capabilities() -> Vec<String> {
    [
        "executionStore",
        "stateStore",
        "jobQueue",
        "jobConsumer",
        "engineMembership",
        PORT_BRIDGE_CAPABILITY_ATOMIC_COMMIT_V1,
        PORT_BRIDGE_CAPABILITY_IDEMPOTENT_COMMIT_V1,
        PORT_BRIDGE_CAPABILITY_REPLAY_V1,
        PORT_BRIDGE_CAPABILITY_LEASES_V1,
        PORT_BRIDGE_CAPABILITY_OUTBOX_V1,
        PORT_BRIDGE_CAPABILITY_QUEUE_DELIVERY_V1,
        PORT_BRIDGE_CAPABILITY_QUEUE_REDELIVERY_V1,
        PORT_BRIDGE_CAPABILITY_QUEUE_ACK_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_SCOPE_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FINGERPRINT_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FENCING_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_RENEWAL_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_ATOMIC_JOURNAL_V1,
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

#[tokio::test]
async fn defaults_to_an_in_memory_composition() {
    // Arrange
    let mut runtime = RuntimeBuilder::new()
        .build()
        .await
        .expect("ephemeral runtime");

    // Act
    runtime.serve().expect("serve runtime");
    let readiness = runtime.host().readiness().await;

    // Assert
    assert!(readiness.ready);
}

#[tokio::test]
async fn decimal_expressions_follow_the_selected_runtime_policy() {
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "runtime-decimal-policy".into(),
            event_schema: Some(json!({ "type": "object" }).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            input: serde_json::Map::from_iter([(
                "value".into(),
                json!({ "$decimal": { "formula": "1 + 2" } }),
            )]),
            ..NodeDefinition::default()
        }],
    );
    let registration = WorkflowRegistration {
        scope: ProductScope::new("test-org", "runtime-policy", "local").expect("scope"),
        definition_id: document.workflow.id.clone(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: DefinitionLifecycle::Validated,
        program: WorkflowProgram::Graph { document },
        invocation_triggers: Vec::new(),
        migration_map: None,
    };
    let mut runtime = RuntimeBuilder::new()
        .with_decimal_expressions(false)
        .build()
        .await
        .expect("runtime with decimal expressions disabled");

    let error = runtime
        .validate_workflow_promotion(&registration)
        .expect_err("runtime profile rejects service-only decimal expressions");

    assert!(matches!(
        error,
        CoreError::Validation(report)
            if report.issues.iter().any(|issue| issue.code == "expression_feature_unavailable")
    ));
}

#[tokio::test]
async fn admission_reports_only_explicitly_bound_capabilities() {
    // Arrange
    let capability = AUDIT_APPEND_CAPABILITY;
    let binding = CapabilityBinding::new(capability, Arc::new(CapabilityProvider))
        .expect("catalog-backed capability binding");
    let runtime = RuntimeBuilder::new()
        .provide_capability(binding)
        .build()
        .await
        .expect("runtime with explicit audit provider");

    // Act
    let invoker = runtime
        .host()
        .ports()
        .connector::<CapabilityConnectorKey>()
        .expect("capability connector is installed");

    // Assert
    assert!(invoker.has_capability(capability));
    assert!(!invoker.has_capability(AUDIT_QUERY_CAPABILITY));
}

#[tokio::test]
async fn remote_composition_requires_a_transport() {
    let builder = RuntimeBuilder::new()
        .with_remote_ports(RemotePortBridgeConfig::new("http://bridge", 1_000));

    let error = match builder.build().await {
        Ok(_) => panic!("transport should be required"),
        Err(error) => error,
    };

    assert!(matches!(error, CoreError::InvalidCommand { .. }));
}

#[tokio::test]
async fn incomplete_or_unhealthy_bridge_is_rejected_without_memory_fallback() {
    for bridge in [
        TestPortBridge {
            capabilities: Vec::new(),
            healthy: Arc::new(AtomicBool::new(true)),
        },
        TestPortBridge {
            capabilities: complete_bridge_capabilities(),
            healthy: Arc::new(AtomicBool::new(false)),
        },
    ] {
        let builder = RuntimeBuilder::new().with_remote_ports(
            RemotePortBridgeConfig::new("http://bridge", 1_000).with_transport(Arc::new(bridge)),
        );
        let error = match builder.build().await {
            Ok(_) => panic!("invalid bridge must not fall back to memory"),
            Err(error) => error,
        };
        assert!(matches!(error, CoreError::Store { .. }));
    }
}

#[tokio::test]
async fn complete_bridge_selects_durable_host_mode() {
    // Arrange
    let builder = RuntimeBuilder::new().with_remote_ports(
        RemotePortBridgeConfig::new("http://bridge", 1_000).with_transport(Arc::new(
            TestPortBridge {
                capabilities: complete_bridge_capabilities(),
                healthy: Arc::new(AtomicBool::new(true)),
            },
        )),
    );
    let mut runtime = builder.build().await.expect("durable bridge");

    // Act
    runtime.serve().expect("serve runtime");
    let readiness = runtime.host().readiness().await;

    // Assert
    assert!(!runtime.host().is_in_memory());
    assert!(readiness.ready);
}

#[tokio::test]
async fn remote_port_bridge_health_controls_readiness_and_recovers() {
    // Arrange
    let healthy = Arc::new(AtomicBool::new(true));
    let bridge = TestPortBridge {
        capabilities: complete_bridge_capabilities(),
        healthy: Arc::clone(&healthy),
    };
    let mut runtime = RuntimeBuilder::new()
        .with_remote_ports(
            RemotePortBridgeConfig::new("http://bridge", 1_000).with_transport(Arc::new(bridge)),
        )
        .build()
        .await
        .expect("durable bridge");
    runtime.serve().expect("serve runtime");
    let readiness = runtime.host().readiness_handle();

    // Act
    healthy.store(false, Ordering::Release);
    let unavailable = readiness.readiness().await;
    healthy.store(true, Ordering::Release);
    let recovered = readiness.readiness().await;

    // Assert
    assert!(!unavailable.ready);
    assert!(
        unavailable
            .diagnostics
            .iter()
            .any(|diagnostic| { diagnostic.code == HostDiagnosticCode::UnhealthyResource })
    );
    assert!(recovered.ready);
}

#[tokio::test]
async fn local_engine_membership_completes_single_host_bridge_composition() {
    // Arrange
    let mut capabilities = complete_bridge_capabilities();
    capabilities.retain(|capability| capability != "engineMembership");
    let builder = RuntimeBuilder::new()
        .with_remote_engine_membership(false)
        .with_remote_ports(
            RemotePortBridgeConfig::new("http://bridge", 1_000).with_transport(Arc::new(
                TestPortBridge {
                    capabilities,
                    healthy: Arc::new(AtomicBool::new(true)),
                },
            )),
        );

    // Act
    let mut runtime = builder
        .build()
        .await
        .expect("single-host bridge composition");
    runtime.serve().expect("serve runtime");
    let readiness = runtime.host().readiness().await;

    // Assert
    assert!(!runtime.host().is_in_memory());
    assert!(readiness.ready, "{readiness:?}");
}

#[cfg(all(feature = "code", feature = "protocol"))]
fn remote_state_workflow_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("remote-state", "1.0.0")
        .entrypoint("remote_state_workflow", |ctx, input| {
            Box::pin(remote_state_workflow(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(all(feature = "code", feature = "protocol"))]
async fn remote_state_workflow(ctx: &mut CodeContext, input: Value) -> Result<Value, CodeError> {
    let _ = ctx;
    Ok(input)
}

#[cfg(all(feature = "code", feature = "protocol"))]
#[derive(Default)]
struct CommonCodeWorkerFixture {
    requests: SyncMutex<Vec<CodeInvocationRequest>>,
}

#[cfg(all(feature = "code", feature = "protocol"))]
#[async_trait]
impl WorkerActivationPort for CommonCodeWorkerFixture {
    async fn activate(
        &self,
        intent: ActivationIntent,
    ) -> Result<WorkerActivationResult, CoreError> {
        let request: CodeInvocationRequest =
            serde_json::from_slice(&intent.task).map_err(|error| CoreError::InvalidCommand {
                reason: format!("invalid Code activation: {error}"),
            })?;
        self.requests
            .lock()
            .expect("Code request lock")
            .push(request.clone());
        if !request.replay_commands.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "fixture expected a single terminal Code batch".into(),
            });
        }

        let commands = vec![
            CodeCommand {
                index: 0,
                name: "SetState".into(),
                boundary_id: None,
                payload: serde_json::to_value(Command::SetState {
                    key: b"greeting".to_vec(),
                    value: b"\"hello\"".to_vec(),
                    content_type: "application/json".into(),
                })
                .expect("encode SetState"),
                required_capabilities: Default::default(),
            },
            CodeCommand {
                index: 1,
                name: "ClearState".into(),
                boundary_id: None,
                payload: serde_json::to_value(Command::ClearState {
                    key: b"greeting".to_vec(),
                })
                .expect("encode ClearState"),
                required_capabilities: Default::default(),
            },
        ];
        let mut progress = CodeProgress::completed(
            CodePayload::inline_json(&json!({"saved": "hello"})).map_err(|error| {
                CoreError::InvalidCommand {
                    reason: error.to_string(),
                }
            })?,
        );
        progress.next_command_index = 2;
        let batch = CodeCommandBatch::new(0, commands, Vec::new(), progress, 0)?;
        if batch.result_digest
            != "sha256:e36e8f3e8832f5ea7f042c6cc1a16dd48633d93fdc4d4caac3d88e8390f8e91b"
        {
            return Err(CoreError::InvalidCommand {
                reason: "fixture Code batch did not match the remote SDK digest".into(),
            });
        }
        let result = serde_json::to_vec(&batch).map_err(|error| CoreError::InvalidCommand {
            reason: format!("encode Code batch: {error}"),
        })?;
        Ok(WorkerActivationResult {
            activation_id: intent.activation_id,
            delivery_attempt: 1,
            fence: 17,
            outcome: ActivationOutcome::Succeeded(result),
        })
    }
}

#[cfg(all(feature = "code", feature = "protocol"))]
#[tokio::test]
async fn external_code_state_batch_commits_through_the_common_scheduler() {
    // Arrange
    let worker = Arc::new(CommonCodeWorkerFixture::default());
    let mut runtime = RuntimeBuilder::new()
        .worker_activation_port(worker.clone())
        .build()
        .await
        .expect("runtime with common Worker port");
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(remote_state_workflow_definition())
        .expect("register Code workflow");
    runtime
        .mount_workflow_extension(
            host::workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code extension");
    let registration =
        CodeWorkerAdapter::from_descriptor(remote_state_workflow_definition().into_descriptor())
            .registration(ProductScope::default())
            .expect("Code registration");
    runtime
        .register_workflow(registration)
        .await
        .expect("register Code workflow");
    runtime.serve().expect("serve runtime");

    // Act
    let started = runtime
        .start_durable_versioned_with_options(
            "remote-state",
            Some("1.0.0"),
            json!({"input": true}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start remote Code workflow");
    let execution = started.execution.expect("execution ref");
    let terminal = TimeTimeout(TimeDuration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("external Code batch completes");

    // Assert
    assert_eq!(terminal.status, WorkflowStatus::Succeeded);
    {
        let requests = worker.requests.lock().expect("Code request lock");
        assert_eq!(requests.len(), 1);
        assert!(requests[0].replay_commands.is_empty());
    }
    let store = runtime
        .read_handle()
        .execution_store()
        .expect("execution store");
    let context = NodeContext::new().with_execution(&execution, "", &ExecutionContext::default());
    let events = store
        .replay_events(&context, &execution)
        .await
        .expect("read execution journal");
    let command_names = events
        .iter()
        .rev()
        .find_map(|event| {
            event
                .after
                .workflow_extension_state
                .values()
                .find_map(|journal| {
                    (!journal.commands.is_empty()).then(|| {
                        journal
                            .commands
                            .iter()
                            .map(|message| match &message.command {
                                Command::SetState { .. } => "set_state",
                                Command::ClearState { .. } => "clear_state",
                                _ => "other",
                            })
                            .collect::<Vec<_>>()
                    })
                })
        })
        .expect("durable Code command journal");
    assert_eq!(command_names, ["set_state", "clear_state"]);
    runtime
        .shutdown(TimeDuration::from_secs(1))
        .await
        .expect("shutdown runtime");
}

#[tokio::test]
async fn builder_seeds_the_live_runtime_configuration_with_the_host_limits() {
    // Arrange
    let mut config = EngineRuntimeConfig::default();
    config.server.max_control_page_size = 32;
    assert!(
        config
            .connectors
            .set("connectors.flektor-docker.maxTimeoutMs", 1_000)
    );

    // Act
    let runtime = RuntimeBuilder::new()
        .with_engine_config(config)
        .build()
        .await
        .expect("runtime");
    let manager = runtime.runtime_config();

    // Assert
    assert!(runtime.host().ports().log_sink.is_some());
    assert_eq!(
        manager.integer_at("server.maxControlPageSize").await,
        Some(32)
    );
    assert_eq!(
        manager
            .integer_at("connectors.flektor-docker.maxTimeoutMs")
            .await,
        Some(1_000)
    );
}
