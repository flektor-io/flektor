use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::yield_now as TaskYieldNow;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

use crate::application::operators::BuiltinOperators;
use crate::application::operators::schema::task_rules;
use crate::contracts::configuration::{
    RuntimeConfigContext, RuntimeConfigProvider, RuntimeConfigSnapshot,
};
use crate::contracts::ports::{
    EffectClass, EffectDeclaration, Error as OperatorError, NodeFactory, NodeOperator, NodeRuntime,
    OperatorDescriptor, OperatorRegistration, Registry,
};
use crate::core_runtime::internal::{
    EngineRuntimeConfig, RuntimeConfigManager, RuntimeConfigReloadOptions,
};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Operation, ResolvedInput, RunOutcome};
use crate::domain::utils::{JsonMap, Version};
use crate::domain::workflow::{Workflow, WorkflowDocument};
use crate::engine_core::host::builder::HostBuilder;
use crate::engine_core::host::config::BuiltinsConfig;
use crate::engine_core::host::product::FlektorRuntime;

struct MutableRuntimeConfigProvider {
    config: Mutex<EngineRuntimeConfig>,
}

impl MutableRuntimeConfigProvider {
    fn new(config: EngineRuntimeConfig) -> Self {
        Self {
            config: Mutex::new(config),
        }
    }

    fn set(&self, config: EngineRuntimeConfig) {
        *self.config.lock().expect("runtime config lock") = config;
    }
}

#[async_trait]
impl RuntimeConfigProvider for MutableRuntimeConfigProvider {
    async fn load(
        &self,
        _context: &RuntimeConfigContext,
    ) -> Result<RuntimeConfigSnapshot, CoreError> {
        let config = self
            .config
            .lock()
            .map_err(|_| CoreError::Message {
                message: "runtime config lock poisoned".into(),
            })?
            .clone();
        let revision = config.worker.concurrency.to_string();
        let values = serde_json::to_value(config)
            .map_err(|_| CoreError::Message {
                message: "runtime config serialization failed".into(),
            })?
            .as_object()
            .cloned()
            .ok_or_else(|| CoreError::Message {
                message: "runtime config must be an object".into(),
            })?;
        Ok(RuntimeConfigSnapshot::new(revision, values))
    }
}

struct BlockingOperator {
    spec: NodeDefinition,
    starts: mpsc::UnboundedSender<oneshot::Sender<()>>,
    active: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
}

struct ActiveNode(Arc<AtomicUsize>);

impl Drop for ActiveNode {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl NodeOperator for BlockingOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, OperatorError> {
        self.active.fetch_add(1, Ordering::SeqCst);
        let _active = ActiveNode(Arc::clone(&self.active));
        let (release, released) = oneshot::channel();
        self.starts
            .send(release)
            .map_err(|_| OperatorError::Message("worker test receiver dropped".into()))?;
        released
            .await
            .map_err(|_| OperatorError::Message("worker test release dropped".into()))?;
        self.completed.fetch_add(1, Ordering::SeqCst);
        Ok(RunOutcome::complete(input.values))
    }
}

impl BlockingOperator {
    fn registry(
        starts: mpsc::UnboundedSender<oneshot::Sender<()>>,
        active: Arc<AtomicUsize>,
        completed: Arc<AtomicUsize>,
    ) -> Arc<dyn Registry> {
        let registry = Arc::new(BuiltinOperators::with_builtins().expect("built-in registry"));
        let spec = Self::node();
        let factory: NodeFactory = Arc::new(move || {
            Box::new(Self {
                spec: spec.clone(),
                starts: starts.clone(),
                active: Arc::clone(&active),
                completed: Arc::clone(&completed),
            })
        });
        registry
            .as_operator_registry()
            .register_task(OperatorRegistration {
                descriptor: OperatorDescriptor {
                    kind: "ACME.TEST:BLOCKING".into(),
                    schema_version: 1,
                    label: "Blocking test operator".into(),
                    description: "Blocking operator for Host reload tests".into(),
                    category: "test".into(),
                    config_schema: json!({"type": "object"})
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    output_schema: json!({"type": "object"})
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    graph_rules: task_rules(false),
                    effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                    ..OperatorDescriptor::default()
                },
                factory,
            })
            .expect("blocking operator registration");
        registry
    }

    fn node() -> NodeDefinition {
        NodeDefinition {
            id: "blocking".into(),
            operation: Operation::Custom("ACME.TEST:BLOCKING".into()),
            ..NodeDefinition::default()
        }
    }

    fn document() -> WorkflowDocument {
        WorkflowDocument::new(
            Version::init(),
            Workflow {
                id: "runtime-reload-concurrency".into(),
                entry: vec!["blocking".into()],
                ..Workflow::default()
            },
            vec![Self::node()],
        )
    }
}

async fn receive_start(
    starts: &mut mpsc::UnboundedReceiver<oneshot::Sender<()>>,
) -> oneshot::Sender<()> {
    timeout(Duration::from_secs(5), starts.recv())
        .await
        .expect("blocking node starts before timeout")
        .expect("blocking node start notification")
}

#[tokio::test]
async fn reloading_worker_concurrency_changes_parallel_node_execution() {
    // Arrange
    let mut config = EngineRuntimeConfig::host_default();
    config.worker.concurrency = 2;
    config.worker.receive_batch_size = 8;
    let provider = Arc::new(MutableRuntimeConfigProvider::new(config.clone()));
    let manager = RuntimeConfigManager::from_provider(
        provider.clone(),
        RuntimeConfigContext::default(),
        RuntimeConfigReloadOptions::default(),
    )
    .await
    .expect("runtime config manager");
    let (starts, mut started) = mpsc::unbounded_channel();
    let active = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let host = HostBuilder::in_memory()
        .registry(BlockingOperator::registry(
            starts,
            Arc::clone(&active),
            Arc::clone(&completed),
        ))
        .builtins(BuiltinsConfig {
            all: false,
            kinds: Vec::new(),
        })
        .build()
        .expect("in-memory host");
    let mut runtime = FlektorRuntime::from_host_with_runtime_manager(host, manager)
        .expect("runtime with config manager");
    runtime.serve().expect("serve host");
    let worker = runtime.worker.as_ref().expect("worker started").clone();
    for index in 0..10 {
        let input = JsonMap::from_iter([("case".into(), Value::from(index))]);
        worker
            .start(&NodeContext::new(), BlockingOperator::document(), input)
            .await
            .expect("start blocking workflow");
    }

    // Act
    let mut releases = Vec::with_capacity(8);
    releases.push(receive_start(&mut started).await);
    releases.push(receive_start(&mut started).await);
    assert_eq!(active.load(Ordering::SeqCst), 2);
    assert!(started.try_recv().is_err());

    config.worker.concurrency = 8;
    provider.set(config.clone());
    assert!(
        runtime
            .reload_runtime_config()
            .await
            .expect("reload to eight")
    );
    for _ in 2..8 {
        releases.push(receive_start(&mut started).await);
    }
    assert_eq!(active.load(Ordering::SeqCst), 8);
    assert_eq!(worker.handle().in_flight(), 8);

    config.worker.concurrency = 2;
    provider.set(config);
    assert!(
        runtime
            .reload_runtime_config()
            .await
            .expect("reload to two")
    );
    let mut remaining = releases.split_off(6);
    for release in releases {
        release.send(()).expect("release first six nodes");
    }
    timeout(Duration::from_secs(5), async {
        while active.load(Ordering::SeqCst) != 2 || worker.handle().in_flight() != 2 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("admission converges to the reduced limit");
    assert!(started.try_recv().is_err());

    remaining
        .remove(0)
        .send(())
        .expect("release one active node");
    remaining.push(receive_start(&mut started).await);
    assert_eq!(active.load(Ordering::SeqCst), 2);
    assert_eq!(worker.handle().in_flight(), 2);
    for release in remaining {
        release.send(()).expect("release remaining nodes");
    }
    let final_release = receive_start(&mut started).await;
    final_release.send(()).expect("release final node");
    timeout(Duration::from_secs(5), async {
        while completed.load(Ordering::SeqCst) != 10 || worker.handle().in_flight() != 0 {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("all blocking nodes complete");
    runtime
        .shutdown(Duration::from_secs(5))
        .await
        .expect("host shutdown");

    // Assert
    assert_eq!(completed.load(Ordering::SeqCst), 10);
    assert_eq!(active.load(Ordering::SeqCst), 0);
}
