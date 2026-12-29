use crate::domain::context::{DurableRng, NodeContext};
use crate::domain::error::{CoreError, NodeFailure};
use crate::domain::node::{NodeDefinition, ResolvedInput, RunOutcome};
use crate::domain::state::FencingToken;
use async_trait::async_trait;
use serde::de::DeserializeOwned;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use thiserror::Error;

use crate::domain::workflow::ToolPin;
use crate::durable_types::HeartbeatRequest;
use crate::durable_types::{DurableCheckpoint, HeartbeatReceipt};
use crate::platform::ExecutionPlatform;
use crate::ports::Registry;
use crate::ports::{
    CacheProvider, DurablePorts, ExecutionPorts, RuntimePortSet, RuntimePorts, SuspensionPorts,
    TOOL_PATHS_METADATA_KEY, TelemetryPorts, ToolEnvironment,
};
/// Marker for adapters that provide one or more integration ports.
pub trait Connector {}

#[derive(Clone, Default)]
/// Runtime capabilities and integration ports available to a node operator.
pub struct NodeRuntime {
    /// Optional cache used by operators that can reuse derived work.
    pub cache: Option<Arc<dyn CacheProvider>>,
    /// Optional platform abstraction for spawning and waiting on native tasks.
    pub execution_platform: Option<Arc<dyn ExecutionPlatform>>,
    /// Identifier of the workflow currently executing.
    pub workflow_id: String,
    /// Optional registry used to resolve operator metadata and factories.
    pub registry: Option<Arc<dyn Registry>>,
    /// Runtime integration ports configured for the workflow.
    pub ports: RuntimePorts,
    /// Tool pins selected by the workflow definition.
    pub tools: BTreeMap<String, ToolPin>,
    /// Whether operators may terminate the current node directly.
    pub allow_node_terminate: bool,
}

impl NodeRuntime {
    /// Creates a runtime from a cache provider and configured ports.
    pub fn new(cache: Option<Arc<dyn CacheProvider>>, ports: RuntimePorts) -> Self {
        Self {
            cache,
            execution_platform: None,
            workflow_id: String::new(),
            registry: None,
            ports,
            tools: BTreeMap::new(),
            allow_node_terminate: false,
        }
    }

    /// Creates a runtime associated with a workflow identifier.
    pub fn with_workflow_id(
        cache: Option<Arc<dyn CacheProvider>>,
        ports: RuntimePorts,
        workflow_id: impl Into<String>,
    ) -> Self {
        Self {
            cache,
            execution_platform: None,
            workflow_id: workflow_id.into(),
            registry: None,
            ports,
            tools: BTreeMap::new(),
            allow_node_terminate: false,
        }
    }

    /// Creates a runtime with ports and no optional cache or registry.
    pub fn with_ports(ports: RuntimePorts) -> Self {
        Self {
            cache: None,
            execution_platform: None,
            workflow_id: String::new(),
            registry: None,
            ports,
            tools: BTreeMap::new(),
            allow_node_terminate: false,
        }
    }

    /// Replaces the tools provisioned for the current workflow.
    pub fn with_tools(mut self, tools: BTreeMap<String, ToolPin>) -> Self {
        self.tools = tools;
        self
    }

    /// Associates a platform abstraction used for native task execution.
    #[doc(hidden)]
    pub fn with_execution_platform(mut self, platform: Arc<dyn ExecutionPlatform>) -> Self {
        self.execution_platform = Some(platform);
        self
    }

    /// Returns the configured execution platform, if one is available.
    pub fn execution_platform(&self) -> Option<&dyn ExecutionPlatform> {
        self.execution_platform.as_deref()
    }

    /// Resolves the complete set of configured durable ports.
    pub fn durable_ports(&self) -> Result<DurablePorts<'_>, CoreError> {
        self.ports.durable()
    }

    /// Provisions the pinned tools and returns their runtime paths.
    pub async fn provision_tools(
        &self,
        context: &NodeContext,
    ) -> Result<Option<ToolEnvironment>, CoreError> {
        if self.tools.is_empty() {
            return Ok(None);
        }
        let provider = self.ports.tool_provisioning.as_ref().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "ToolProvisioningPort for a pinned workflow".into(),
            }
        })?;
        let environment = provider.provision(context, &self.tools).await?;
        environment.validate(&self.tools)?;
        Ok(Some(environment))
    }

    /// Returns a context with provisioned tool paths in execution metadata.
    pub async fn context_with_tools(
        &self,
        context: &NodeContext,
    ) -> Result<NodeContext, CoreError> {
        let Some(environment) = self.provision_tools(context).await? else {
            return Ok(context.clone());
        };
        let mut derived = context.clone();
        derived.execution.metadata.insert(
            TOOL_PATHS_METADATA_KEY.into(),
            serde_json::to_value(environment.paths).map_err(|_error| CoreError::Message {
                message: format!("encode tool environment: {error}", error = "<redacted>"),
            })?,
        );
        Ok(derived)
    }

    /// Resolves durable ports after checking the operator's declared requirements.
    pub fn durable_ports_for(
        &self,
        required: &RuntimePortSet,
    ) -> Result<DurablePorts<'_>, CoreError> {
        self.ports.durable_for(required)
    }

    /// Resolves the configured ports used by node suspension operations.
    pub fn suspension_ports(&self) -> Result<SuspensionPorts<'_>, CoreError> {
        self.ports.suspension()
    }

    /// Resolves the configured telemetry ports.
    pub fn telemetry_ports(&self) -> Result<TelemetryPorts<'_>, CoreError> {
        self.ports.telemetry()
    }

    /// Resolves the configured execution ports.
    pub fn execution_ports(&self) -> Result<ExecutionPorts<'_>, CoreError> {
        self.ports.execution()
    }

    /// Derives a deterministic random-number generator for the current node attempt.
    pub fn random(&self, context: &NodeContext) -> DurableRng {
        let seed = context
            .execution
            .random_seed
            .unwrap_or_else(|| DurableRng::derive_execution_seed(&context.execution.execution));
        DurableRng::new(DurableRng::derive_node_seed(
            seed,
            &context.execution.invocation_id,
            context.execution.attempt as i32,
        ))
    }

    /// Persists a worker heartbeat using the execution command port.
    pub async fn record_heartbeat(
        &self,
        context: &NodeContext,
        owner_id: impl Into<String>,
        fencing_token: FencingToken,
        attempt: i32,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<HeartbeatReceipt, CoreError> {
        let durable = self.ports.durable()?;
        let control = durable
            .control()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "ExecutionCommandPort for heartbeat".into(),
            })?;
        let execution = context.execution.execution_ref()?;
        control
            .record_heartbeat(HeartbeatRequest {
                execution,
                invocation_id: context.execution.invocation_id.clone(),
                owner_id: owner_id.into(),
                fencing_token,
                attempt,
                checkpoint,
                recorded_at: context.now(),
            })
            .await
    }

    /// Fetches the current durable checkpoint for this node invocation.
    pub async fn checkpoint(
        &self,
        context: &NodeContext,
    ) -> Result<Option<DurableCheckpoint>, CoreError> {
        let durable = self.ports.durable()?;
        let control = durable
            .control()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "ExecutionCommandPort for checkpoint".into(),
            })?;
        let execution = context.execution.execution_ref()?;
        control
            .checkpoint(&execution, &context.execution.invocation_id)
            .await
    }
}

impl fmt::Debug for NodeRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeRuntime")
            .field("cache", &self.cache.as_ref().map(|_| "<CacheProvider>"))
            .field("workflow_id", &self.workflow_id)
            .field("registry", &self.registry.as_ref().map(|_| "<Registry>"))
            .field(
                "execution_platform",
                &self
                    .execution_platform
                    .as_ref()
                    .map(|_| "<ExecutionPlatform>"),
            )
            .field("tools", &self.tools.keys().collect::<Vec<_>>())
            .field("allow_node_terminate", &self.allow_node_terminate)
            .field("ports", &self.ports)
            .finish()
    }
}

#[async_trait]
/// Creates and runs an operator for a resolved workflow node.
pub trait NodeOperator: Send + Sync {
    /// Returns the operator's node definition and declared inputs.
    fn spec(&self) -> &NodeDefinition;

    /// Validates operator configuration before it is used.
    fn validate(&self) -> Result<(), CoreError> {
        Ok(())
    }

    /// Executes the operator for one node invocation.
    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error>;
}

/// Wraps an operator with a replacement node identifier.
pub struct NamedNode {
    inner: Arc<dyn NodeOperator>,
    spec: NodeDefinition,
}

impl NamedNode {
    /// Returns the operator wrapped with the supplied trimmed node name.
    pub fn wrap(node: Arc<dyn NodeOperator>, name: impl Into<String>) -> Arc<dyn NodeOperator> {
        let mut spec = node.spec().clone();
        spec.id = name.into().trim().to_string();
        Arc::new(Self { inner: node, spec })
    }
}

#[async_trait]
impl NodeOperator for NamedNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        self.inner.validate()
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.inner.run(context, input, runtime).await
    }
}

#[derive(Debug, Error)]
#[non_exhaustive]
/// Classified failure returned by a node operator.
pub enum Error {
    /// An operator-defined error message.
    #[error("<redacted>")]
    Message(String),

    /// A terminal or retryable node failure with a redacted detail.
    #[error("node failed: <redacted>")]
    Failed(String),

    /// A panic caught at the operator execution boundary.
    #[error("internal operator panic intercepted: <redacted>")]
    InternalPanic(String),

    /// A node failure with an explicit code and retry classification.
    #[error("classified node failure: <redacted>")]
    Classified(Box<NodeFailure>),
}

impl Error {
    /// Returns the message together with the text that the display form hides.
    ///
    /// The engine stores this text as the failure of the node, after removing secret values.
    pub fn detail(&self) -> String {
        match self {
            Self::Message(message) | Self::Failed(message) => message.clone(),
            Self::InternalPanic(message) => {
                ["internal operator panic intercepted: ", message].concat()
            }
            Self::Classified(failure) => failure.message.clone(),
        }
    }
}

/// Thread-safe factory for constructing a node operator instance.
pub type NodeFactory = Arc<dyn Fn() -> Box<dyn NodeOperator> + Send + Sync>;

/// Deserializes and validates an operator's configuration type.
pub trait OperatorConfig: DeserializeOwned + Sized {
    /// Checks configuration invariants after deserialization.
    fn validate(&self) -> Result<(), CoreError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::{ErrorCode, FailureBehavior};
    use crate::domain::node::Operation;
    use crate::ports::ToolProvisioningPort;

    use crate::ports::node::{
        Arc, CoreError, Error, FencingToken, NamedNode, NodeContext, NodeDefinition, NodeFactory,
        NodeFailure, NodeOperator, NodeRuntime, OperatorConfig, ResolvedInput, RunOutcome,
        RuntimePortSet, RuntimePorts, TOOL_PATHS_METADATA_KEY, ToolEnvironment, ToolPin,
        async_trait,
    };
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct StubOperator {
        spec: NodeDefinition,
        valid: bool,
    }

    #[async_trait]
    impl NodeOperator for StubOperator {
        fn spec(&self) -> &NodeDefinition {
            &self.spec
        }

        fn validate(&self) -> Result<(), CoreError> {
            if self.valid {
                Ok(())
            } else {
                Err(CoreError::Message {
                    message: "stub is invalid".into(),
                })
            }
        }

        async fn run(
            &self,
            _context: &NodeContext,
            _input: ResolvedInput,
            _runtime: &NodeRuntime,
        ) -> Result<RunOutcome, Error> {
            Err(Error::Failed("stub".into()))
        }
    }

    #[derive(serde::Deserialize)]
    struct StubConfig {
        limit: u32,
    }

    impl OperatorConfig for StubConfig {}

    struct ToolProvider;

    #[async_trait]
    impl ToolProvisioningPort for ToolProvider {
        async fn provision(
            &self,
            _context: &NodeContext,
            _pins: &BTreeMap<String, ToolPin>,
        ) -> Result<ToolEnvironment, CoreError> {
            Ok(ToolEnvironment {
                paths: BTreeMap::from([(String::from("jq"), String::from("/tools/jq"))]),
            })
        }
    }

    fn operator(valid: bool) -> Arc<dyn NodeOperator> {
        Arc::new(StubOperator {
            spec: NodeDefinition {
                id: "inner".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
            valid,
        })
    }

    #[test]
    fn the_runtime_constructors_agree_on_everything_but_the_workflow_id() {
        // Arrange
        let ports = RuntimePorts::default();

        // Act
        let bare = NodeRuntime::new(None, ports.clone());
        let named = NodeRuntime::with_workflow_id(None, ports.clone(), "  orders  ");
        let only_ports = NodeRuntime::with_ports(ports);

        // Assert
        assert!(bare.workflow_id.is_empty());
        assert_eq!(named.workflow_id, "  orders  ");
        assert!(only_ports.cache.is_none());
        assert!(!bare.allow_node_terminate);
        assert!(bare.registry.is_none());
    }

    #[test]
    fn the_port_views_report_what_the_runtime_is_missing() {
        // Arrange
        let runtime = NodeRuntime::default();
        let required = RuntimePortSet::parse(&["scheduler".into()]).expect("port set");

        // Act
        let durable = runtime.durable_ports();
        let durable_for = runtime.durable_ports_for(&required);
        let suspension = runtime.suspension_ports();
        let telemetry = runtime.telemetry_ports();
        let execution = runtime.execution_ports();

        // Assert
        assert!(durable.is_ok());
        assert!(durable_for.is_err());
        assert!(suspension.is_ok());
        assert!(telemetry.is_ok());
        assert!(execution.is_ok());
    }

    #[test]
    fn the_random_stream_is_derived_from_the_execution_and_the_attempt() {
        // Arrange
        let runtime = NodeRuntime::default();
        let mut context = NodeContext::new();
        context.execution.invocation_id = "inv-1".into();

        // Act
        let first = runtime.random(&context).next_u64();
        let again = runtime.random(&context).next_u64();
        context.execution.attempt = 2;
        let retried = runtime.random(&context).next_u64();

        // Assert
        assert_eq!(first, again);
        assert_ne!(first, retried);
    }

    #[test]
    fn a_seeded_execution_overrides_the_derived_seed() {
        // Arrange
        let runtime = NodeRuntime::default();
        let mut context = NodeContext::new();
        context.execution.invocation_id = "inv-1".into();
        let derived = runtime.random(&context).next_u64();
        context.execution.random_seed = Some(99);

        // Act
        let seeded = runtime.random(&context).next_u64();

        // Assert
        assert_ne!(derived, seeded);
    }

    #[tokio::test]
    async fn heartbeat_and_checkpoint_need_an_execution_command_port() {
        // Arrange
        let runtime = NodeRuntime::default();
        let context = NodeContext::new();

        // Act
        let heartbeat = runtime
            .record_heartbeat(&context, "owner", FencingToken(1), 1, None)
            .await;
        let checkpoint = runtime.checkpoint(&context).await;

        // Assert
        assert!(matches!(
            heartbeat,
            Err(CoreError::AdapterNotConfigured { .. })
        ));
        assert!(matches!(
            checkpoint,
            Err(CoreError::AdapterNotConfigured { .. })
        ));
    }

    #[tokio::test]
    async fn pinned_tools_are_provisioned_and_propagated_as_invocation_metadata() {
        let pin: ToolPin =
            "jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                .parse()
                .expect("pin");
        let runtime = NodeRuntime {
            tools: BTreeMap::from([(String::from("jq"), pin)]),
            ports: RuntimePorts {
                tool_provisioning: Some(Arc::new(ToolProvider)),
                ..RuntimePorts::default()
            },
            ..NodeRuntime::default()
        };

        let context = runtime
            .context_with_tools(&NodeContext::new())
            .await
            .expect("tool context");

        assert_eq!(
            context.execution.metadata[TOOL_PATHS_METADATA_KEY]["jq"],
            "/tools/jq"
        );
    }

    #[tokio::test]
    async fn pinned_tools_fail_closed_without_a_provisioning_provider() {
        let pin: ToolPin =
            "jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                .parse()
                .expect("pin");
        let runtime = NodeRuntime {
            tools: BTreeMap::from([(String::from("jq"), pin)]),
            ..NodeRuntime::default()
        };

        let result = runtime.provision_tools(&NodeContext::new()).await;

        assert!(matches!(
            result,
            Err(CoreError::AdapterNotConfigured { adapter: message })
                if message.contains("ToolProvisioningPort")
        ));
    }

    #[test]
    fn the_runtime_debug_form_hides_the_wired_adapters() {
        // Arrange
        let runtime = NodeRuntime {
            registry: None,
            workflow_id: "orders".into(),
            ..NodeRuntime::default()
        };

        // Act
        let rendered = format!("{runtime:?}");

        // Assert
        assert!(rendered.contains("NodeRuntime"));
        assert!(rendered.contains("orders"));
        assert!(!rendered.contains("CacheProvider"));
    }

    #[tokio::test]
    async fn a_named_node_renames_the_spec_and_delegates_everything_else() {
        // Arrange
        let inner = operator(true);
        let runtime = NodeRuntime::default();
        let context = NodeContext::new();

        // Act
        let named = NamedNode::wrap(inner, "  charge  ");
        let invalid = NamedNode::wrap(operator(false), "charge");
        let outcome = named
            .run(&context, ResolvedInput::default(), &runtime)
            .await;

        // Assert
        assert_eq!(named.spec().id, "charge");
        assert_eq!(named.spec().operation, Operation::Mapping);
        assert!(named.validate().is_ok());
        assert!(invalid.validate().is_err());
        assert!(matches!(outcome, Err(Error::Failed(_))));
    }

    #[test]
    fn every_operator_error_renders_its_own_message() {
        // Arrange
        let errors = [
            Error::Message("plain".into()),
            Error::Failed("boom".into()),
            Error::InternalPanic("panic".into()),
            Error::Classified(Box::new(NodeFailure::new(
                ErrorCode::Internal,
                "classified",
                FailureBehavior::retry(),
            ))),
        ];

        // Act
        let rendered = errors.each_ref().map(ToString::to_string);

        // Assert
        assert!(matches!(&errors[0], Error::Message(message) if message == "plain"));
        assert_eq!(rendered[0], "<redacted>");
        assert!(rendered[1].starts_with("node failed:"));
        assert!(rendered[2].starts_with("internal operator panic intercepted:"));
        assert!(rendered[3].starts_with("classified node failure:"));
    }

    #[test]
    fn a_node_factory_builds_a_fresh_operator_on_every_call() {
        // Arrange
        let factory: NodeFactory = Arc::new(|| {
            Box::new(StubOperator {
                spec: NodeDefinition {
                    id: "built".into(),
                    ..NodeDefinition::default()
                },
                valid: true,
            })
        });

        // Act
        let first = factory();
        let second = factory();

        // Assert
        assert_eq!(first.spec().id, "built");
        assert_eq!(second.spec().id, "built");
    }

    #[test]
    fn an_operator_config_validates_by_default() {
        // Arrange
        let wire = serde_json::json!({"limit": 5});

        // Act
        let config: StubConfig = serde_json::from_value(wire).expect("config");
        let result = config.validate();

        // Assert
        assert_eq!(config.limit, 5);
        assert!(result.is_ok());
    }
}
