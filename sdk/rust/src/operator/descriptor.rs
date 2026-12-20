#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
/// Typed input envelope passed to an operator implementation.
#[allow(missing_docs)]
pub struct OperatorInput<T> {
    pub value: T,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
/// Value and optional metadata returned by an operator.
#[allow(missing_docs)]
pub struct OperatorOutput<T> {
    pub value: T,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, Value>,
}

impl<T> OperatorOutput<T> {
    /// Creates an output with no metadata.
    pub fn new(value: T) -> Self {
        Self {
            value,
            metadata: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Execution identity, retry attempt, and deadline supplied to an operator.
#[allow(missing_docs)]
pub struct OperatorContext {
    pub execution_id: String,
    pub invocation_id: String,
    pub idempotency_key: String,
    #[serde(default)]
    pub attempt: u32,
    pub deadline_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
/// Stable code and safe diagnostic returned when operator work fails.
#[allow(missing_docs)]
pub struct OperatorError {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl OperatorError {
    fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable: false,
            details: None,
        }
    }

    /// Creates an error describing an invalid operator manifest.
    pub fn invalid_manifest(message: impl Into<String>) -> Self {
        Self {
            code: "INVALID_MANIFEST".into(),
            message: message.into(),
            retryable: false,
            details: None,
        }
    }

    /// Creates an error describing an invalid operator input value.
    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self {
            code: "INVALID_INPUT".into(),
            message: message.into(),
            retryable: false,
            details: None,
        }
    }
}

/// Application-owned typed operator extension point.
///
/// Implementations provide a stable kind, a manifest, and asynchronous execution for typed values.
pub trait Operator: Send + Sync + 'static {
    /// Stable kind identifier declared by the operator manifest.
    const KIND: &'static str;

    /// Deserialized input type accepted by this operator.
    type Input: DeserializeOwned + Send;
    /// Serialized output type produced by this operator.
    type Output: Serialize + Send;

    /// Returns the manifest that describes compatibility and execution requirements.
    fn manifest() -> OperatorManifest;

    /// Executes one invocation with its durable execution context.
    fn execute<'a>(
        &'a self,
        input: OperatorInput<Self::Input>,
        context: OperatorContext,
    ) -> BoxFuture<'a, Result<OperatorOutput<Self::Output>, OperatorError>>;
}

/// Runtime dispatch interface implemented automatically for [`Operator`] values.
///
/// Consumers should implement [`Operator`] instead of providing a custom runtime dispatcher.
#[allow(private_bounds)]
/// Object-safe runtime adapter for values that implement [`Operator`].
pub trait DynOperator: DynOperatorSealed + Send + Sync + 'static {
    /// Returns the registered operator kind.
    fn kind(&self) -> &'static str;
    /// Returns the current operator manifest.
    fn manifest(&self) -> OperatorManifest;
    /// Executes a JSON-valued invocation.
    fn execute<'a>(
        &'a self,
        input: OperatorInput<Value>,
        context: OperatorContext,
    ) -> BoxFuture<'a, Result<OperatorOutput<Value>, OperatorError>>;
}

impl<T: Operator> DynOperatorSealed for T {}

impl<T: Operator> DynOperator for T {
    fn kind(&self) -> &'static str {
        T::KIND
    }

    fn manifest(&self) -> OperatorManifest {
        T::manifest()
    }

    fn execute<'a>(
        &'a self,
        input: OperatorInput<Value>,
        context: OperatorContext,
    ) -> BoxFuture<'a, Result<OperatorOutput<Value>, OperatorError>> {
        Box::pin(async move {
            let typed = serde_json::from_value(input.value)
                .map_err(|error| OperatorError::invalid_input(error.to_string()))?;
            let output = Operator::execute(self, OperatorInput { value: typed }, context).await?;
            let value = serde_json::to_value(output.value)
                .map_err(|error| OperatorError::invalid_input(error.to_string()))?;
            Ok(OperatorOutput {
                value,
                metadata: output.metadata,
            })
        })
    }
}

impl<T: DynOperator + ?Sized> DynOperatorSealed for Arc<T> {}

impl<T: DynOperator + ?Sized> DynOperator for Arc<T> {
    fn kind(&self) -> &'static str {
        (**self).kind()
    }

    fn manifest(&self) -> OperatorManifest {
        (**self).manifest()
    }

    fn execute<'a>(
        &'a self,
        input: OperatorInput<Value>,
        context: OperatorContext,
    ) -> BoxFuture<'a, Result<OperatorOutput<Value>, OperatorError>> {
        (**self).execute(input, context)
    }
}

#[derive(Default)]
#[non_exhaustive]
/// Registry of operator implementations indexed by kind and manifest version.
#[allow(missing_docs)]
pub struct OperatorRegistry {
    operators: BTreeMap<(String, u32), Arc<dyn DynOperator>>,
}

impl OperatorRegistry {
    /// Validates and registers a typed operator, rejecting duplicate kind and version pairs.
    pub fn register<O: Operator>(&mut self, operator: O) -> Result<(), OperatorError> {
        self.register_dyn(Arc::new(operator))
    }

    /// Validates and registers an object-safe operator implementation.
    pub fn register_dyn(&mut self, operator: Arc<dyn DynOperator>) -> Result<(), OperatorError> {
        let manifest = operator.manifest();
        manifest.validate()?;
        if operator.kind() != manifest.kind {
            return Err(OperatorError::invalid_manifest(
                "operator kind does not match its manifest",
            ));
        }
        let key = (manifest.kind.clone(), manifest.version);
        if self.operators.contains_key(&key) {
            return Err(OperatorError::new(
                "OPERATOR_COLLISION",
                format!("operator {}@{} is already registered", key.0, key.1),
            ));
        }
        self.operators.insert(key, operator);
        Ok(())
    }

    /// Returns the implementation registered for a kind and manifest version.
    pub fn get(&self, kind: &str, version: u32) -> Option<Arc<dyn DynOperator>> {
        self.operators.get(&(kind.to_owned(), version)).cloned()
    }

    /// Returns manifests for all registered operators.
    pub fn manifests(&self) -> Vec<OperatorManifest> {
        self.operators
            .values()
            .map(|operator| operator.manifest())
            .collect()
    }

    /// Returns whether the registry contains no operators.
    pub fn is_empty(&self) -> bool {
        self.operators.is_empty()
    }
}

/// Extension methods for the SDK-owned runtime operator registry.
///
/// This trait is sealed because applications register handlers by implementing [`Operator`].
///
/// ```compile_fail
/// use flektor_sdk::plugins::operators::{FlektorRuntimeOperators, Operator, OperatorError};
/// use std::sync::Arc;
///
/// struct ExternalRuntime;
///
/// impl FlektorRuntimeOperators for ExternalRuntime {
///     fn register_operator<O: Operator>(&mut self, _: O) -> Result<(), OperatorError> {
///         unimplemented!()
///     }
///
///     fn register_dyn_operator(
///         &mut self,
///         _: Arc<dyn flektor_sdk::plugins::operators::DynOperator>,
///     ) -> Result<(), OperatorError> {
///         unimplemented!()
///     }
/// }
/// ```
#[allow(private_bounds)]
pub trait FlektorRuntimeOperators: FlektorRuntimeOperatorsSealed {
    /// Registers a typed operator before the runtime starts.
    fn register_operator<O: Operator>(&mut self, operator: O) -> Result<(), OperatorError>;

    /// Registers an object-safe operator before the runtime starts.
    fn register_dyn_operator(
        &mut self,
        operator: Arc<dyn DynOperator>,
    ) -> Result<(), OperatorError>;
}

struct HostedOperator {
    spec: NodeDefinition,
    operator: Arc<dyn DynOperator>,
}

#[async_trait]
impl NodeOperator for HostedOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        self.operator
            .manifest()
            .validate()
            .map_err(|error| CoreError::Message {
                message: error.message,
            })
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        let execution = &context.execution;
        let operator_context = OperatorContext {
            execution_id: execution.execution.execution_id.to_string(),
            invocation_id: execution.invocation_id.clone(),
            idempotency_key: execution.idempotency_key.clone(),
            attempt: execution.attempt.max(0) as u32,
            deadline_ms: execution.deadline_at.map(|deadline| {
                deadline
                    .signed_duration_since(context.now())
                    .num_milliseconds()
                    .max(0) as u64
            }),
        };
        let output = self
            .operator
            .execute(
                OperatorInput {
                    value: Value::Object(input.values),
                },
                operator_context,
            )
            .await
            .map_err(|error| Error::Failed(format!("{}: {}", error.code, error.message)))?;
        let values = match output.value {
            Value::Object(values) => values,
            value => JsonMap::from_iter([(String::from("value"), value)]),
        };
        Ok(RunOutcome::complete(values))
    }
}

impl FlektorRuntimeOperatorsSealed for FlektorRuntime {}

impl FlektorRuntimeOperators for FlektorRuntime {
    fn register_operator<O: Operator>(&mut self, operator: O) -> Result<(), OperatorError> {
        self.register_dyn_operator(Arc::new(operator))
    }

    fn register_dyn_operator(
        &mut self,
        operator: Arc<dyn DynOperator>,
    ) -> Result<(), OperatorError> {
        let manifest = operator.manifest();
        manifest.validate()?;
        if self.host().lifecycle_state() != HostLifecycleState::Built {
            return Err(OperatorError::new(
                "RUNTIME_NOT_ACCEPTING_REGISTRATIONS",
                "operators must be registered before the runtime starts",
            ));
        }
        let descriptor = manifest.descriptor()?;
        let kind = manifest.kind.clone();
        let hosted = operator.clone();
        let factory: NodeFactory = Arc::new(move || {
            Box::new(HostedOperator {
                spec: NodeDefinition {
                    operation: Operation::Custom(kind.clone()),
                    type_declared: true,
                    ..NodeDefinition::default()
                },
                operator: hosted.clone(),
            })
        });
        self.host()
            .registry()
            .as_operator_registry()
            .register_task(OperatorRegistration {
                descriptor,
                factory,
            })
            .map_err(|error| OperatorError::new("OPERATOR_REGISTRATION_FAILED", error.to_string()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Constraints used to select a compatible backend for an operator invocation.
#[allow(missing_docs)]
pub struct OperatorSelectionRequest {
    pub kind: String,
    pub version: u32,
    #[serde(default)]
    pub execution_mode: Option<ExecutionMode>,
    #[serde(default)]
    pub preferred_backends: Vec<String>,
    #[serde(default)]
    pub require_trusted: bool,
    #[serde(default)]
    pub require_verified_artifact: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Availability and trust evidence reported for an operator backend.
#[allow(missing_docs)]
pub struct OperatorBackendCandidate {
    pub kind: String,
    pub version: u32,
    pub backend: String,
    #[serde(default)]
    pub artifact_digest: Option<String>,
    #[serde(default)]
    pub trusted: bool,
    #[serde(default)]
    pub artifact_verified: bool,
    #[serde(default)]
    pub available: bool,
}

/// Selects the highest-priority available backend satisfying the request and manifest.
///
/// Preferred backend order breaks ties; remaining ties are resolved by backend name and artifact
/// digest to keep selection deterministic.
pub fn select_backend<'a>(
    request: &OperatorSelectionRequest,
    manifest: &OperatorManifest,
    candidates: &'a [OperatorBackendCandidate],
) -> Result<&'a OperatorBackendCandidate, OperatorError> {
    manifest.validate()?;
    if manifest.kind != request.kind || manifest.version != request.version {
        return Err(OperatorError::new(
            "OPERATOR_NOT_FOUND",
            "no manifest matches the requested operator",
        ));
    }

    let mut eligible = candidates
        .iter()
        .filter(|candidate| {
            candidate.kind == request.kind
                && candidate.version == request.version
                && manifest.compatible_backends.contains(&candidate.backend)
                && request
                    .execution_mode
                    .is_none_or(|mode| manifest.execution_modes.contains(&mode))
        })
        .filter(|candidate| {
            (!request.require_trusted && self_trust_allows(manifest.trust, candidate.trusted))
                || (request.require_trusted && candidate.trusted)
        })
        .filter(|candidate| {
            (!request.require_verified_artifact || candidate.artifact_verified)
                && manifest
                    .artifact_digest()
                    .is_none_or(|digest| candidate.artifact_digest.as_deref() == Some(digest))
        })
        .filter(|candidate| candidate.available)
        .collect::<Vec<_>>();

    eligible.sort_by_key(|candidate| {
        (
            request
                .preferred_backends
                .iter()
                .position(|backend| backend == &candidate.backend)
                .unwrap_or(usize::MAX),
            candidate.backend.clone(),
            candidate.artifact_digest.clone().unwrap_or_default(),
        )
    });

    eligible.into_iter().next().ok_or_else(|| {
        OperatorError::new(
            "OPERATOR_UNAVAILABLE",
            format!("no compatible backend is available for {}", request.kind),
        )
    })
}

fn self_trust_allows(trust: OperatorTrust, candidate_trusted: bool) -> bool {
    !matches!(trust, OperatorTrust::Trusted) || candidate_trusted
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
/// Validated operator manifest paired with the bytes of its executable artifact.
#[allow(missing_docs)]
pub struct OperatorPackage {
    pub manifest: OperatorManifest,
    pub artifact: Vec<u8>,
}

impl OperatorPackage {
    /// Starts building a package around a typed operator implementation.
    pub fn builder<O: Operator>(operator: O) -> OperatorPackageBuilder<O> {
        OperatorPackageBuilder {
            operator,
            mode: ExecutionMode::Embedded,
        }
    }

    /// Validates the manifest and checks the artifact against its declared SHA-256 digest.
    pub fn validate(&self) -> Result<(), OperatorError> {
        self.manifest.validate()?;
        let Some(expected) = self.manifest.artifact_digest() else {
            return Err(OperatorError::invalid_manifest(
                "operator package must declare an artifact digest",
            ));
        };
        let actual = format!("sha256:{}", hex::encode(Sha256::digest(&self.artifact)));
        if expected != actual {
            return Err(OperatorError::new(
                "ARTIFACT_DIGEST_MISMATCH",
                format!("expected {expected}, computed {actual}"),
            ));
        }
        Ok(())
    }
}

#[non_exhaustive]
/// Builder for registering an operator with the SDK runtime.
#[allow(missing_docs)]
pub struct OperatorPackageBuilder<O> {
    operator: O,
    mode: ExecutionMode,
}

impl<O: Operator> OperatorPackageBuilder<O> {
    /// Selects the execution mode recorded for the operator package.
    pub fn mode(mut self, mode: ExecutionMode) -> Self {
        self.mode = mode;
        self
    }

    /// Registers the operator with a runtime that has not started yet.
    pub fn register_into(self, runtime: &mut FlektorRuntime) -> Result<(), OperatorError> {
        let _mode = self.mode;
        runtime.register_operator(self.operator)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Runtime placement supported by the operator package API.
pub enum OperatorRuntime {
    #[default]
    /// Runs the operator within the Host process.
    Embedded,
    /// Runs the operator in an isolated execution environment.
    Isolated,
}
