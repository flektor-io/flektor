use crate::code::code_contracts::{ActivationCodeExt, ActivationCompletionCodeExt};
use crate::code::code_contracts::{
    CODE_WORKER_CAPABILITY, CodeBoundaryOutcome, CodeCommandBatch, CodeExtensionState,
    CodeInvocationIdentity, CodeInvocationRequest, CodePayload, CodeProgress, CodeVersionDecision,
    CodeWorkerError as ContractCodeWorkerError, CodeWorkerErrorCategory,
};
use crate::code::code_runtime::{CodeContext, CodeError, ResolveError};
use crate::code::manifest::{
    CodeWorkflowManifest, HandlerConcurrency, HandlerKind, HandlerManifest, PayloadDescriptor,
    SdkIdentity,
};
use crate::code::shared_core::{CoreVm, VmOptions};
use chrono::{DateTime, Utc};
use flektor_contracts::domain::{
    context::ProductScope,
    error::CoreError,
    extension::{AppendOnlyHistory, Command, CommandMessage, NotificationMessage, ValueOrFailure},
    runtime::{TraceContext, VersionRange as ProtocolVersionRange},
    utils::Version,
    workflow::{
        DefinitionArtifact, DefinitionDigest, DefinitionProvenance, WorkflowProgram,
        WorkflowRegistration,
    },
};
use flektor_contracts::durable_record::DurableExecution;
use flektor_contracts::durable_signals::UpdateCompletion;
use flektor_contracts::durable_signals::{HandlerKey, HandlerRegistry};
use flektor_contracts::ports::{
    Activation, ActivationCompletion, ActivationIntent, ActivationOutcome, WorkerActivationPort,
};
use flektor_core::engine_api::{
    WorkflowArtifactRef, WorkflowCommandBatch, WorkflowExecutionContext, WorkflowExecutor,
    WorkflowExtension, WorkflowOwnerKey, WorkflowRegistrer,
};
use serde::ser::SerializeSeq;
use serde::{Serialize, Serializer};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::any::TypeId;
use std::collections::BTreeMap;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::error::Error as ErrorError;
use std::fmt::Debug as FmtDebug;
use std::fmt::Display as FmtDisplay;
use std::fmt::Result as FmtResult;
use std::fmt::{Display, Formatter};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc as SyncArc;
use std::sync::OnceLock as SyncOnceLock;

mod message_handlers;
use flektor_contracts::domain::error::{ErrorCode, ErrorPhase, FlektorError};
use message_handlers::CodeMessageHandlerIdentity;
use message_handlers::CodeMessageHandlers;
pub use message_handlers::{
    CodeMessageContext, CodeMessageUpdate, CodeQueryHandlerFn, CodeUpdateHandler,
    CodeUpdateHandlerFn, CodeUpdateValidatorFn,
};

/// Part of every Rust Code digest. Running executions find their code by that digest, so this value
/// stays the same across SDK releases and changes only when the artifact format breaks.
const ARTIFACT_SDK_VERSION: &str = "0.1.0";

#[derive(Clone, Debug, PartialEq, Eq)]
/// Immutable workflow metadata used to register and execute a Code workflow.
pub struct CodeWorkflowDescriptor {
    manifest: CodeWorkflowManifest,
    workflow_id: &'static str,
    entrypoint: &'static str,
    boundaries: &'static [&'static str],
}

impl CodeWorkflowDescriptor {
    /// Creates a workflow descriptor from its identity and declared requirements.
    pub fn new(
        id: &'static str,
        version: &'static str,
        entrypoint: &'static str,
        boundaries: &'static [&'static str],
        capabilities: &'static [&'static str],
    ) -> Self {
        let manifest = CodeWorkflowManifest {
            protocol: ProtocolVersionRange::v1(),
            sdk: SdkIdentity {
                language: "rust".into(),
                version: ARTIFACT_SDK_VERSION.into(),
            },
            code_version: version.into(),
            handlers: vec![HandlerManifest {
                name: "run".into(),
                kind: HandlerKind::WorkflowMain,
                input: PayloadDescriptor {
                    content_type: "application/json".into(),
                    schema: Default::default(),
                },
                output: PayloadDescriptor {
                    content_type: "application/json".into(),
                    schema: Default::default(),
                },
                concurrency: HandlerConcurrency::PerKey,
            }],
            capabilities: capabilities
                .iter()
                .map(|capability| (*capability).to_owned())
                .collect(),
            commands: ["version".into()].into(),
        };
        Self {
            manifest,
            workflow_id: id,
            entrypoint,
            boundaries,
        }
    }

    /// Returns the validated Code manifest represented by this descriptor.
    pub fn manifest(&self) -> &CodeWorkflowManifest {
        &self.manifest
    }

    /// Returns the workflow identifier.
    pub fn workflow_id(&self) -> &str {
        self.workflow_id
    }

    /// Returns the Code workflow version.
    pub fn version(&self) -> &str {
        &self.manifest.code_version
    }

    /// Returns the declared workflow entrypoint name.
    pub fn entrypoint(&self) -> &str {
        self.entrypoint
    }

    /// Returns the durable boundary names declared for this workflow.
    pub fn boundaries(&self) -> &'static [&'static str] {
        self.boundaries
    }

    /// Computes the canonical digest used to bind registrations to executors.
    pub fn digest(&self) -> DefinitionDigest {
        DefinitionDigest::from_canonical_bytes(&self.canonical_bytes())
    }

    #[expect(
        clippy::expect_used,
        reason = "CodeWorkflowArtifact contains internally constructed fields that implement serialization."
    )]
    fn canonical_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&CodeWorkflowArtifact {
            workflow_id: self.workflow_id.into(),
            manifest: self.manifest.clone(),
            entrypoint: self.entrypoint.into(),
            boundaries: self
                .boundaries
                .iter()
                .map(|boundary| (*boundary).into())
                .collect(),
        })
        .expect("code workflow artifact is serializable")
    }

    /// Creates a core workflow registration for this descriptor in the supplied scope.
    pub fn registration(
        &self,
        scope: ProductScope,
    ) -> Result<WorkflowRegistration, CodeWorkerError> {
        self.validate()?;
        let artifact =
            DefinitionArtifact::stage(self.canonical_bytes(), DefinitionProvenance::local());
        Ok(WorkflowRegistration {
            scope,
            definition_id: self.workflow_id.to_owned(),
            version: self
                .version()
                .parse::<Version>()
                .map_err(|error| CodeWorkerError::InvalidManifest(error.to_string()))?,
            version_tag: None,
            source_ref: None,
            artifact,
            lifecycle: Default::default(),
            program: WorkflowProgram::Extension {
                owner_key: WorkflowOwnerKey::new("code")
                    .map_err(|error| CodeWorkerError::InvalidManifest(error.to_string()))?
                    .to_string(),
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        })
    }

    fn validate(&self) -> Result<(), CodeWorkerError> {
        self.manifest
            .validate()
            .map_err(|error| CodeWorkerError::InvalidManifest(error.to_string()))?;
        if self.workflow_id.trim().is_empty() || self.workflow_id.trim() != self.workflow_id {
            return Err(CodeWorkerError::InvalidManifest(
                "workflow id must be non-empty and trimmed".into(),
            ));
        }
        self.version()
            .parse::<Version>()
            .map_err(|error| CodeWorkerError::InvalidManifest(error.to_string()))?;
        let mut boundaries = CollectionsBTreeSet::new();
        if self.boundaries.iter().any(|boundary| {
            boundary.trim().is_empty()
                || boundary.trim() != *boundary
                || !boundaries.insert(*boundary)
        }) {
            return Err(CodeWorkerError::InvalidManifest(
                "durable boundary names must be unique, non-empty, trimmed literals".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Canonically serialized descriptor and entrypoint data for a Code workflow.
pub struct CodeWorkflowArtifact {
    pub(crate) workflow_id: String,
    pub(crate) manifest: CodeWorkflowManifest,
    pub(crate) entrypoint: String,
    pub(crate) boundaries: Vec<String>,
}

impl CodeWorkflowArtifact {
    /// Returns the workflow identifier stored in this artifact.
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    /// Returns the Code manifest stored in this artifact.
    pub fn manifest(&self) -> &CodeWorkflowManifest {
        &self.manifest
    }

    /// Returns the entrypoint name stored in this artifact.
    pub fn entrypoint(&self) -> &str {
        &self.entrypoint
    }

    /// Consumes the artifact and returns its manifest.
    pub fn into_manifest(self) -> CodeWorkflowManifest {
        self.manifest
    }
}

#[derive(Clone, Debug)]
struct ResolvedCodeArtifact {
    digest: String,
    entrypoint: String,
    language: String,
}

fn resolve_code_artifact(
    workflow_id: &str,
    workflow_version: &str,
    digest: &str,
    canonical_bytes: &[u8],
) -> Result<ResolvedCodeArtifact, CoreError> {
    let (manifest, entrypoint) = if let Ok(artifact) =
        serde_json::from_slice::<CodeWorkflowArtifact>(canonical_bytes)
    {
        if artifact.workflow_id != workflow_id {
            return Err(CoreError::InvalidCommand {
                reason: "Code artifact workflow identity does not match its registration".into(),
            });
        }
        (artifact.manifest, artifact.entrypoint)
    } else {
        (
            serde_json::from_slice::<CodeWorkflowManifest>(canonical_bytes).map_err(|_error| {
                CoreError::InvalidCommand {
                    reason: format!(
                        "Code registration artifact is not a recognized manifest: {error}",
                        error = "<redacted>"
                    ),
                }
            })?,
            "run".into(),
        )
    };
    manifest.validate()?;
    if manifest.code_version != workflow_version
        || entrypoint.trim().is_empty()
        || entrypoint.len() > 256
    {
        return Err(CoreError::InvalidCommand {
            reason: "Code artifact version or entrypoint does not match its registration".into(),
        });
    }
    Ok(ResolvedCodeArtifact {
        digest: digest.into(),
        entrypoint,
        language: manifest.sdk.language,
    })
}

/// Declares the versioned metadata for a Code workflow type.
pub trait CodeWorkflowRegistration {
    /// Returns the descriptor used to register this workflow type.
    fn descriptor() -> CodeWorkflowDescriptor;
}

/// Provides an executable entrypoint for a registered Code workflow type.
pub trait CodeWorkflowEntryPoint: CodeWorkflowRegistration {
    /// Runs one invocation with its deterministic context and decoded input.
    fn invoke(
        context: &mut CodeContext,
        input: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, CodeError>> + Send + '_>>;
}

/// Sendable boxed future returned by a Code workflow entrypoint.
pub type CodeEntrypointFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Value, CodeError>> + Send + 'a>>;

/// Function pointer compatible with the SDK Code entrypoint contract.
pub type CodeEntrypointFn = for<'a> fn(&'a mut CodeContext, Value) -> CodeEntrypointFuture<'a>;

#[derive(Clone, Debug)]
/// Executable workflow definition assembled by [`CodeWorkflowBuilder`].
pub struct CodeWorkflowDefinition {
    descriptor: CodeWorkflowDescriptor,
    run: CodeEntrypointFn,
    message_handlers: CodeMessageHandlers,
}

impl CodeWorkflowDefinition {
    /// Starts building a Code workflow with the supplied identity and version.
    pub fn builder(id: &'static str, version: &'static str) -> CodeWorkflowBuilder {
        CodeWorkflowBuilder {
            id,
            version,
            boundaries: &[],
            capabilities: &[],
            message_handlers: CodeMessageHandlers::default(),
        }
    }

    /// Returns the workflow metadata for this definition.
    pub fn descriptor(&self) -> &CodeWorkflowDescriptor {
        &self.descriptor
    }

    /// Consumes the definition and returns its workflow metadata.
    pub fn into_descriptor(self) -> CodeWorkflowDescriptor {
        self.descriptor
    }

    /// Returns the function pointer used to execute the workflow.
    pub fn entrypoint_fn(&self) -> CodeEntrypointFn {
        self.run
    }
}

#[derive(Clone, Debug)]
/// Fluent builder for an executable Code workflow definition.
pub struct CodeWorkflowBuilder {
    id: &'static str,
    version: &'static str,
    boundaries: &'static [&'static str],
    capabilities: &'static [&'static str],
    message_handlers: CodeMessageHandlers,
}

impl CodeWorkflowBuilder {
    /// Declares named durable boundaries used by replay and version compatibility.
    pub fn boundaries(mut self, boundaries: &'static [&'static str]) -> Self {
        self.boundaries = boundaries;
        self
    }

    /// Declares runtime capabilities required by the workflow.
    pub fn capabilities(mut self, capabilities: &'static [&'static str]) -> Self {
        self.capabilities = capabilities;
        self
    }

    /// Declares a named signal handler in the versioned Code manifest.
    pub fn signal_handler(mut self, name: &'static str) -> Self {
        self.message_handlers.signal(name);
        self
    }

    /// Declares and registers a read-only query handler.
    pub fn query_handler(mut self, name: &'static str, handler: CodeQueryHandlerFn) -> Self {
        self.message_handlers.query(name, handler);
        self
    }

    /// Declares an update handler with pre-admission validation and post-admission execution.
    pub fn update_handler(mut self, name: &'static str, handler: CodeUpdateHandler) -> Self {
        self.message_handlers.update(name, handler);
        self
    }

    /// Validates an entrypoint and completes the workflow definition.
    pub fn entrypoint(
        self,
        name: &'static str,
        run: CodeEntrypointFn,
    ) -> Result<CodeWorkflowDefinition, CodeWorkerError> {
        if name.trim().is_empty() || name.trim() != name || name.len() > 256 {
            return Err(CodeWorkerError::InvalidManifest(
                "entrypoint name must be non-empty, trimmed, and at most 256 bytes".into(),
            ));
        }
        let mut capabilities = CollectionsBTreeSet::new();
        if self.capabilities.iter().any(|capability| {
            capability.trim().is_empty()
                || capability.trim() != *capability
                || !capabilities.insert(*capability)
        }) {
            return Err(CodeWorkerError::InvalidManifest(
                "capability names must be unique, non-empty, trimmed literals".into(),
            ));
        }
        let mut descriptor = CodeWorkflowDescriptor::new(
            self.id,
            self.version,
            name,
            self.boundaries,
            self.capabilities,
        );
        descriptor
            .manifest
            .handlers
            .extend(self.message_handlers.manifest());
        descriptor.validate()?;
        Ok(CodeWorkflowDefinition {
            descriptor,
            run,
            message_handlers: self.message_handlers,
        })
    }
}

impl FmtDebug for CodeEntrypointIdentity {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::Type(_) => formatter.write_str("Type"),
            Self::Function { entrypoint, .. } => write!(formatter, "Function({entrypoint:#x})"),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
enum CodeEntrypointIdentity {
    Type(TypeId),
    Function {
        entrypoint: usize,
        message_handlers: Vec<CodeMessageHandlerIdentity>,
    },
}

/// Executes Code workflow invocations and converts their results to worker commands.
pub struct CodeWorkerAdapter {
    descriptor: CodeWorkflowDescriptor,
}

impl CodeWorkerAdapter {
    /// Creates an adapter using the descriptor supplied by a workflow type.
    pub fn from_registration<T: CodeWorkflowRegistration>() -> Self {
        Self::from_descriptor(T::descriptor())
    }

    /// Creates an adapter from an existing validated workflow descriptor.
    pub fn from_descriptor(descriptor: CodeWorkflowDescriptor) -> Self {
        Self { descriptor }
    }

    /// Returns the descriptor used by this adapter.
    pub fn descriptor(&self) -> &CodeWorkflowDescriptor {
        &self.descriptor
    }

    /// Creates a core workflow registration in the supplied product scope.
    pub fn registration(
        &self,
        scope: ProductScope,
    ) -> Result<WorkflowRegistration, CodeWorkerError> {
        self.descriptor.registration(scope)
    }

    /// Executes one request using the entrypoint provided by a workflow type.
    pub async fn execute<T: CodeWorkflowEntryPoint>(
        &self,
        request: CodeInvocationRequest,
    ) -> Result<CodeCommandBatch, ContractCodeWorkerError> {
        self.execute_with(request, T::invoke).await
    }

    /// Executes one request using an explicit entrypoint function.
    pub async fn execute_with(
        &self,
        request: CodeInvocationRequest,
        run: CodeEntrypointFn,
    ) -> Result<CodeCommandBatch, ContractCodeWorkerError> {
        request.validate().map_err(invalid_worker_error)?;
        self.descriptor.validate().map_err(invalid_worker_error)?;
        if request.identity.node_id != "__main__"
            || request.entrypoint != self.descriptor.entrypoint()
            || request.manifest_digest != self.descriptor.digest().as_str()
        {
            return Err(ContractCodeWorkerError::new(
                "CODE_WORKER_DIGEST_MISMATCH",
                CodeWorkerErrorCategory::Digest,
                "code worker document or manifest identity does not match the registration",
            ));
        }
        if request.cancellation_requested {
            return Err(ContractCodeWorkerError::new(
                "CODE_WORKER_CANCELLED",
                CodeWorkerErrorCategory::Cancelled,
                "code invocation was cancelled by the engine",
            ));
        }
        let initialization = request.vm_initialization().map_err(invalid_worker_error)?;
        let mut context = CodeContext::new(CoreVm::new(
            initialization.start,
            initialization.journal,
            initialization.notifications,
            VmOptions::default(),
        ))
        .with_boundary_history(request.identity.clone(), request.boundary_history)
        .and_then(|context| context.with_version_history(request.version_history))
        .map_err(code_error)?;
        let invocation = run(&mut context, initialization.input).await;
        let suspension_requested = context.suspension_requested();
        let progress = match invocation {
            Ok(_) if suspension_requested => {
                CodeProgress::suspended(context.next_command_index(), "awaiting-completion")
            }
            Err(CodeError::Resolve(ResolveError::Pending)) if suspension_requested => {
                CodeProgress::suspended(context.next_command_index(), "awaiting-completion")
            }
            Err(error @ CodeError::VersionUnsupported { .. }) => {
                CodeProgress::failed(context.next_command_index(), code_error(error))
            }
            Err(error) => return Err(code_error(error)),
            Ok(output) => CodeProgress::completed(
                CodePayload::inline_json(&output).map_err(invalid_worker_error)?,
            ),
        };
        context
            .into_command_batch(
                request.replay_commands.len() as u32,
                request.observed_cursor,
                progress,
            )
            .map_err(code_error)
    }

    /// Executes one Code invocation carried by the common Worker activation envelope.
    ///
    /// The returned completion preserves the activation lease identity. The common Worker
    /// stream remains responsible for delivery, fencing, acknowledgement, and retry policy;
    /// Code owns decoding the opaque task and encoding its command batch.
    pub async fn execute_activation<T: CodeWorkflowEntryPoint>(
        &self,
        activation: &Activation,
        session_id: impl Into<String>,
    ) -> Result<ActivationCompletion, CodeWorkerError> {
        self.execute_activation_with(activation, session_id, T::invoke)
            .await
    }

    /// Executes an activation with an explicit entrypoint and preserves its lease identity.
    pub async fn execute_activation_with(
        &self,
        activation: &Activation,
        session_id: impl Into<String>,
        run: CodeEntrypointFn,
    ) -> Result<ActivationCompletion, CodeWorkerError> {
        let request = activation
            .code_invocation()
            .map_err(|error| CodeWorkerError::InvalidActivation(error.to_string()))?;
        let outcome = match self.execute_with(request, run).await {
            Ok(batch) => {
                let bytes = serde_json::to_vec(&batch).map_err(|_error| {
                    CodeWorkerError::InvalidActivation(format!(
                        "encode code command batch: {error}",
                        error = "<redacted>"
                    ))
                })?;
                ActivationOutcome::Succeeded(bytes)
            }
            Err(error) => {
                error
                    .validate()
                    .map_err(|error| CodeWorkerError::InvalidActivation(error.to_string()))?;
                let mut envelope = FlektorError::new(
                    ErrorCode::Internal,
                    ErrorPhase::NodeRun,
                    error.message.clone(),
                )
                .with_details(vec![serde_json::json!({
                    "code": error.code,
                    "category": error.category,
                })]);
                envelope.retryable = error.retryable;
                envelope.terminal = error.terminal;
                ActivationOutcome::Failed(Box::new(envelope))
            }
        };
        let completion = ActivationCompletion {
            activation_id: activation.activation_id.clone(),
            session_id: session_id.into(),
            lease_token: activation.lease_token.clone(),
            fence: activation.fence,
            outcome,
        };
        completion
            .validate()
            .map_err(|error| CodeWorkerError::InvalidActivation(error.to_string()))?;
        Ok(completion)
    }
}

fn invalid_worker_error(error: impl FmtDisplay) -> ContractCodeWorkerError {
    ContractCodeWorkerError::new(
        "CODE_WORKER_INVALID",
        CodeWorkerErrorCategory::Invalid,
        error.to_string(),
    )
}

fn code_error(error: CodeError) -> ContractCodeWorkerError {
    match error {
        CodeError::VersionUnsupported {
            change_id,
            journaled,
            min_supported,
            max_supported,
        } => ContractCodeWorkerError::new(
            "CODE_VERSION_UNSUPPORTED",
            CodeWorkerErrorCategory::Pausable,
            "Code workflow version is outside the supported range",
        )
        .with_details(serde_json::Map::from_iter([
            ("changeId".into(), Value::String(change_id)),
            ("journaled".into(), Value::from(journaled)),
            ("minSupported".into(), Value::from(min_supported)),
            ("maxSupported".into(), Value::from(max_supported)),
        ])),
        error => invalid_worker_error(error),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failure to validate, register, or dispatch a Code workflow.
pub enum CodeWorkerError {
    /// The Code manifest or descriptor is invalid.
    InvalidManifest(String),
    /// A different workflow entrypoint conflicts with an existing registration.
    RegistrationConflict(String),
    /// No executable entrypoint is registered for the requested digest.
    ExecutorUnavailable(String),
    /// The activation envelope or its Code payload is invalid.
    InvalidActivation(String),
}

impl CodeWorkerError {
    /// Returns the message together with the reason that the display text hides.
    pub fn detail(&self) -> String {
        match self {
            Self::InvalidManifest(reason) => ["invalid code manifest: ", reason].concat(),
            Self::RegistrationConflict(workflow) => {
                ["code worker registration conflict: ", workflow].concat()
            }
            Self::InvalidActivation(reason) => {
                ["invalid code worker activation: ", reason].concat()
            }
            other => other.to_string(),
        }
    }
}

impl Display for CodeWorkerError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::InvalidManifest(_message) => {
                formatter.write_str("invalid code manifest: <redacted>")
            }
            Self::RegistrationConflict(_key) => {
                formatter.write_str("code worker registration conflict: <redacted>")
            }
            Self::ExecutorUnavailable(digest) => {
                write!(
                    formatter,
                    "code worker executor is not registered: {digest}"
                )
            }
            Self::InvalidActivation(_message) => {
                formatter.write_str("invalid code worker activation: <redacted>")
            }
        }
    }
}

impl ErrorError for CodeWorkerError {}

#[derive(Default)]
/// Stores Code workflow descriptors and routes activations to registered entrypoints.
pub struct CodeWorkerRegistry {
    workers: BTreeMap<(String, String), CodeWorkflowDescriptor>,
    dispatchers: BTreeMap<String, RegisteredActivationDispatcher>,
    message_handlers: HandlerRegistry,
}

type ActivationDispatchFuture =
    Pin<Box<dyn Future<Output = Result<ActivationCompletion, CodeWorkerError>> + Send>>;
type ActivationDispatcher =
    SyncArc<dyn Fn(Activation, String) -> ActivationDispatchFuture + Send + Sync>;

struct RegisteredActivationDispatcher {
    entrypoint: CodeEntrypointIdentity,
    dispatch: ActivationDispatcher,
}

impl CodeWorkerRegistry {
    /// Registers the descriptor declared by a Code workflow type.
    pub fn register<T: CodeWorkflowRegistration>(&mut self) -> Result<(), CodeWorkerError> {
        self.register_descriptor(T::descriptor())
    }

    /// Registers an executable Code entrypoint for common Worker activations.
    ///
    /// The dispatcher is selected by the validated manifest digest carried in the activation
    /// task. Callers cannot choose an owner or executor through activation data.
    pub fn register_entrypoint<T: CodeWorkflowEntryPoint + 'static>(
        &mut self,
    ) -> Result<(), CodeWorkerError> {
        let descriptor = T::descriptor();
        self.register_dispatcher(
            descriptor,
            CodeEntrypointIdentity::Type(TypeId::of::<T>()),
            T::invoke,
            &CodeMessageHandlers::default(),
        )
    }

    /// Registers a Code workflow built with [`CodeWorkflowDefinition::builder`].
    ///
    /// Registering the same definition again is idempotent; a different entrypoint function
    /// for the same artifact digest is a conflict.
    pub fn register_workflow(
        &mut self,
        definition: CodeWorkflowDefinition,
    ) -> Result<(), CodeWorkerError> {
        let CodeWorkflowDefinition {
            descriptor,
            run,
            message_handlers,
        } = definition;
        let identity = CodeEntrypointIdentity::Function {
            entrypoint: run as usize,
            message_handlers: message_handlers.identity(),
        };
        self.register_dispatcher(descriptor, identity, run, &message_handlers)
    }

    fn register_dispatcher(
        &mut self,
        descriptor: CodeWorkflowDescriptor,
        identity: CodeEntrypointIdentity,
        run: CodeEntrypointFn,
        message_handlers: &CodeMessageHandlers,
    ) -> Result<(), CodeWorkerError> {
        self.register_descriptor(descriptor.clone())?;
        let digest = descriptor.digest().to_string();
        if let Some(existing) = self.dispatchers.get(&digest) {
            if existing.entrypoint == identity {
                return Ok(());
            }
            return Err(CodeWorkerError::RegistrationConflict(format!(
                "{}@{}",
                descriptor.workflow_id(),
                descriptor.version()
            )));
        }
        message_handlers.register(
            &mut self.message_handlers,
            descriptor.workflow_id(),
            descriptor.version(),
        );
        self.dispatchers.insert(
            digest,
            RegisteredActivationDispatcher {
                entrypoint: identity,
                dispatch: SyncArc::new(move |activation, session_id| {
                    let adapter = CodeWorkerAdapter::from_descriptor(descriptor.clone());
                    Box::pin(async move {
                        adapter
                            .execute_activation_with(&activation, session_id, run)
                            .await
                    })
                }),
            },
        );
        Ok(())
    }

    /// Routes a common Worker activation to its registered Code entrypoint.
    pub async fn execute_activation(
        &self,
        activation: Activation,
        session_id: impl Into<String>,
    ) -> Result<ActivationCompletion, CodeWorkerError> {
        let request = activation
            .code_invocation()
            .map_err(|error| CodeWorkerError::InvalidActivation(error.to_string()))?;
        let dispatcher = self.dispatchers.get(&request.manifest_digest).ok_or(
            CodeWorkerError::ExecutorUnavailable(request.manifest_digest),
        )?;
        (dispatcher.dispatch)(activation, session_id.into()).await
    }

    /// Validates and registers a Code workflow descriptor with this worker.
    pub fn register_descriptor(
        &mut self,
        descriptor: CodeWorkflowDescriptor,
    ) -> Result<(), CodeWorkerError> {
        descriptor.validate()?;
        let key = (
            descriptor.workflow_id().to_owned(),
            descriptor.version().to_owned(),
        );
        if let Some(existing) = self.workers.get(&key)
            && existing.digest() != descriptor.digest()
        {
            return Err(CodeWorkerError::RegistrationConflict(format!(
                "{}@{}",
                "<redacted>", "<redacted>"
            )));
        }
        self.workers.insert(key, descriptor);
        Ok(())
    }

    /// Returns a registered workflow descriptor by identifier and version.
    pub fn get(&self, workflow_id: &str, version: &str) -> Option<&CodeWorkflowDescriptor> {
        self.workers
            .get(&(workflow_id.to_owned(), version.to_owned()))
    }

    /// Iterates over all descriptors registered with this registry.
    pub fn descriptors(&self) -> impl Iterator<Item = &CodeWorkflowDescriptor> {
        self.workers.values()
    }

    /// Returns a snapshot of declared Code handlers for a `DurableCommandRouter`.
    pub fn control_handlers(&self) -> SyncArc<HandlerRegistry> {
        SyncArc::new(self.message_handlers.clone())
    }

    fn query_message(
        &self,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<Value, CoreError> {
        let handler = self
            .message_handlers
            .query(&HandlerKey::new(
                &snapshot.workflow_id,
                &snapshot.version,
                name,
            ))
            .ok_or(CoreError::MessageHandlerUnavailable)?;
        handler.execute(snapshot, payload)
    }

    fn validate_message_update(
        &self,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<(), CoreError> {
        let handler = self
            .message_handlers
            .update(&HandlerKey::new(
                &snapshot.workflow_id,
                &snapshot.version,
                name,
            ))
            .ok_or(CoreError::MessageHandlerUnavailable)?;
        handler.validate(snapshot, payload)
    }

    fn execute_message_update(
        &self,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<UpdateCompletion, CoreError> {
        let handler = self
            .message_handlers
            .update(&HandlerKey::new(
                &snapshot.workflow_id,
                &snapshot.version,
                name,
            ))
            .ok_or(CoreError::MessageHandlerUnavailable)?;
        handler.execute(snapshot, payload)
    }
}

/// Builds the Code extension mounted by a common Host from a prepared registry.
///
/// Register all executable entrypoints before sharing the registry with a Host. The same
/// activation identity, replay commands, notifications, lease, and fence are passed to Code;
/// returned commands are converted to the neutral engine batch before crossing the seam.
pub fn workflow_extension(
    workers: SyncArc<CodeWorkerRegistry>,
) -> Result<WorkflowExtension, CoreError> {
    let implementation = SyncArc::new(CodeWorkflowExtension { workers });
    WorkflowExtension::new(implementation.clone(), implementation)
}

struct CodeWorkflowExtension {
    workers: SyncArc<CodeWorkerRegistry>,
}

impl CodeWorkflowExtension {
    fn resolve_artifact(
        &self,
        workflow_id: &str,
        workflow_version: &str,
        scope: ProductScope,
        digest: &str,
        canonical_bytes: &[u8],
    ) -> Result<ResolvedCodeArtifact, CoreError> {
        if let Some(descriptor) = self.workers.get(workflow_id, workflow_version) {
            let registration =
                descriptor
                    .registration(scope)
                    .map_err(|error| CoreError::InvalidCommand {
                        reason: error.to_string(),
                    })?;
            if registration.artifact.digest.to_string() != digest
                || registration.artifact.canonical_bytes != canonical_bytes
            {
                return Err(CoreError::PolicyRejected {
                    reason: "Code registration artifact does not match its executable entrypoint"
                        .into(),
                });
            }
        }
        resolve_code_artifact(workflow_id, workflow_version, digest, canonical_bytes)
    }
}

impl WorkflowRegistrer for CodeWorkflowExtension {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: valid Code owner key."
    )]
    fn owner_key(&self) -> &WorkflowOwnerKey {
        static OWNER: SyncOnceLock<WorkflowOwnerKey> = SyncOnceLock::new();
        OWNER.get_or_init(|| WorkflowOwnerKey::new("code").expect("valid Code owner key"))
    }

    fn validate_registration(&self, registration: &WorkflowRegistration) -> Result<(), CoreError> {
        if registration.program.owner_key() != <Self as WorkflowRegistrer>::owner_key(self).as_str()
        {
            return Err(CoreError::InvalidCommand {
                reason: "workflow registration reached the wrong owner".into(),
            });
        }
        self.resolve_artifact(
            &registration.definition_id,
            &registration.version.to_string(),
            registration.scope.clone(),
            &registration.artifact.digest.to_string(),
            &registration.artifact.canonical_bytes,
        )?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl WorkflowExecutor for CodeWorkflowExtension {
    fn owner_key(&self) -> &WorkflowOwnerKey {
        <Self as WorkflowRegistrer>::owner_key(self)
    }

    fn signal_declared(&self, workflow_id: &str, version: &str, name: &str) -> bool {
        self.workers
            .message_handlers
            .signal_declared(&HandlerKey::new(workflow_id, version, name))
    }

    fn query_declared(&self, workflow_id: &str, version: &str, name: &str) -> bool {
        self.workers
            .message_handlers
            .query(&HandlerKey::new(workflow_id, version, name))
            .is_some()
    }

    fn update_declared(&self, workflow_id: &str, version: &str, name: &str) -> bool {
        self.workers
            .message_handlers
            .update(&HandlerKey::new(workflow_id, version, name))
            .is_some()
    }

    fn query_message(
        &self,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<Value, CoreError> {
        self.workers.query_message(snapshot, name, payload)
    }

    fn validate_message_update(
        &self,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<(), CoreError> {
        self.workers
            .validate_message_update(snapshot, name, payload)
    }

    fn execute_message_update(
        &self,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<UpdateCompletion, CoreError> {
        self.workers.execute_message_update(snapshot, name, payload)
    }

    async fn execute(
        &self,
        artifact: WorkflowArtifactRef,
        context: WorkflowExecutionContext,
        worker_activation: Option<&dyn WorkerActivationPort>,
    ) -> Result<WorkflowCommandBatch, CoreError> {
        let resolved_artifact = self.resolve_artifact(
            &context.workflow_id,
            &context.version.to_string(),
            context.scope.clone(),
            artifact.digest(),
            artifact.canonical_bytes(),
        )?;

        let identity = CodeInvocationIdentity::new(
            context.scope.clone(),
            context.execution.clone(),
            "__main__",
            context.invocation_attempt,
        )?;
        let base_command_index = u32::try_from(context.replay_commands.len()).map_err(|_| {
            CoreError::InvalidCommand {
                reason: "workflow command journal exceeds the index range".into(),
            }
        })?;
        let observed_cursor = context.observed_cursor;
        let invocation_id = identity.invocation_id.clone();
        let previous_extension_state = context.extension_state.clone();
        let code_state = CodeExtensionState::decode(&context.extension_state)?;
        let request = CodeInvocationRequest {
            identity,
            activation_id: invocation_id.clone(),
            workflow_id: context.workflow_id.clone(),
            workflow_version: context.version.to_string(),
            document_digest: artifact.digest().into(),
            manifest_digest: resolved_artifact.digest,
            entrypoint: resolved_artifact.entrypoint,
            language: resolved_artifact.language,
            now: context.now,
            input: CodePayload::inline_json(&context.input)?,
            replay_commands: Vec::new(),
            notifications: Vec::new(),
            boundary_history: code_state.boundaries,
            version_history: code_state.version_decisions,
            observed_cursor: context.observed_cursor,
            deadline_at: context.deadline_at,
            trace_context: context.trace_context,
            cancellation_requested: context.cancellation_requested,
        };
        let task = serde_json::to_vec(&BorrowedCodeInvocationRequest {
            identity: &request.identity,
            activation_id: &request.activation_id,
            workflow_id: &request.workflow_id,
            workflow_version: &request.workflow_version,
            document_digest: &request.document_digest,
            manifest_digest: &request.manifest_digest,
            entrypoint: &request.entrypoint,
            language: &request.language,
            now: &request.now,
            input: &request.input,
            replay_commands: BorrowedCodeReplayCommands(&context.replay_commands),
            notifications: BorrowedCodeNotifications(&context.notifications),
            boundary_history: &request.boundary_history,
            version_history: &request.version_history,
            observed_cursor: request.observed_cursor,
            deadline_at: request.deadline_at.as_ref(),
            trace_context: request.trace_context.as_ref(),
            cancellation_requested: request.cancellation_requested,
        })
        .map_err(|_error| CoreError::InvalidCommand {
            reason: format!("encode Code activation: {error}", error = "<redacted>"),
        })?;
        if let Some(worker_activation) = worker_activation {
            // The logical Code invocation remains stable while replay data changes. The common
            // durable Worker activation identifies this exact payload so a resumed invocation
            // cannot collide with the prior activation's stored intent.
            let activation_id = code_worker_activation_id(&task);
            let deadline_ms = context.deadline_at.map_or(0, |deadline| {
                deadline
                    .signed_duration_since(context.now)
                    .num_milliseconds()
                    .max(1) as u64
            });
            let intent = ActivationIntent {
                activation_id: activation_id.clone(),
                idempotency_key: activation_id.clone(),
                task,
                queue: "default".into(),
                worker_id: None,
                deadline_ms,
                correlation_id: Some(context.execution.execution_id.to_string()),
                attempt: request.identity.attempt,
                manifest_digest: Some(request.manifest_digest.clone()),
                required_capabilities: [CODE_WORKER_CAPABILITY.to_owned()].into(),
                required_ports: Default::default(),
                deployment_pin: None,
            };
            let result = worker_activation.activate(intent).await?;
            if result.activation_id != activation_id
                || result.fence == 0
                || result.delivery_attempt == 0
            {
                return Err(CoreError::InvalidCommand {
                    reason: "Code worker result does not match its durable activation".into(),
                });
            }
            ActivationCompletion::outcome_into_workflow_batch(
                result.outcome,
                base_command_index,
                observed_cursor,
                &previous_extension_state,
            )
        } else {
            let activation = Activation {
                activation_id: invocation_id,
                delivery_attempt: context.delivery_attempt,
                idempotency_key: request.identity.idempotency_key.clone(),
                lease_token: context.lease_token.clone(),
                task,
                fence: context.fence,
                lease_expires_at: context.lease_expires_at,
            };
            let completion = self
                .workers
                .execute_activation(activation, context.session_id.clone())
                .await
                .map_err(|error| CoreError::Message {
                    message: error.to_string(),
                })?;
            if completion.activation_id != request.activation_id
                || completion.session_id != context.session_id
                || completion.lease_token != context.lease_token
                || completion.fence != context.fence
            {
                return Err(CoreError::InvalidCommand {
                    reason: "Code completion does not match the common activation lease".into(),
                });
            }
            completion.into_workflow_batch(
                base_command_index,
                observed_cursor,
                &previous_extension_state,
            )
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BorrowedCodeInvocationRequest<'a> {
    identity: &'a CodeInvocationIdentity,
    activation_id: &'a str,
    workflow_id: &'a str,
    workflow_version: &'a str,
    document_digest: &'a str,
    manifest_digest: &'a str,
    entrypoint: &'a str,
    language: &'a str,
    now: &'a DateTime<Utc>,
    input: &'a CodePayload,
    replay_commands: BorrowedCodeReplayCommands<'a>,
    notifications: BorrowedCodeNotifications<'a>,
    boundary_history: &'a [CodeBoundaryOutcome],
    version_history: &'a [CodeVersionDecision],
    observed_cursor: u32,
    deadline_at: Option<&'a DateTime<Utc>>,
    trace_context: Option<&'a TraceContext>,
    cancellation_requested: bool,
}

struct BorrowedCodeReplayCommands<'a>(&'a AppendOnlyHistory<CommandMessage>);

impl Serialize for BorrowedCodeReplayCommands<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for message in self.0.iter() {
            sequence.serialize_element(&BorrowedCodeCommand {
                index: message.index,
                name: message.command.name(),
                boundary_id: None,
                payload: &message.command,
                required_capabilities: &[],
            })?;
        }
        sequence.end()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BorrowedCodeCommand<'a> {
    index: u32,
    name: &'static str,
    boundary_id: Option<&'a str>,
    payload: &'a Command,
    required_capabilities: &'static [&'static str],
}

struct BorrowedCodeNotifications<'a>(&'a AppendOnlyHistory<NotificationMessage>);

impl Serialize for BorrowedCodeNotifications<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for notification in self.0.iter() {
            let result = match &notification.result {
                ValueOrFailure::Value {
                    bytes,
                    content_type,
                } => BorrowedCodeNotificationResult::Value {
                    bytes,
                    content_type,
                },
                ValueOrFailure::Void => BorrowedCodeNotificationResult::Void,
                ValueOrFailure::Failure(failure) => BorrowedCodeNotificationResult::Failure {
                    code: &failure.code,
                    message: &failure.message,
                    retryable: failure.retryable,
                },
            };
            sequence.serialize_element(&BorrowedCodeNotification {
                completion_id: notification.completion_id,
                result,
            })?;
        }
        sequence.end()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BorrowedCodeNotification<'a> {
    completion_id: u32,
    result: BorrowedCodeNotificationResult<'a>,
}

#[derive(Serialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum BorrowedCodeNotificationResult<'a> {
    Value {
        bytes: &'a [u8],
        content_type: &'a str,
    },
    Void,
    Failure {
        code: &'a str,
        message: &'a str,
        retryable: bool,
    },
}

fn code_worker_activation_id(task: &[u8]) -> String {
    format!("code-worker:{}", hex::encode(Sha256::digest(task)))
}

#[cfg(test)]
#[path = "code_host_tests.rs"]
mod tests;
