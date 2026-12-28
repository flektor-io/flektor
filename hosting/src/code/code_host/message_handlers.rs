use crate::code::code_runtime::CodeError;
use crate::code::manifest::{HandlerConcurrency, HandlerKind, HandlerManifest, PayloadDescriptor};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::durable_record::DurableExecution;
use flektor_contracts::durable_signals::{
    HandlerKey, HandlerRegistry, QueryHandler, UpdateCompletion, UpdateHandler,
};
use serde_json::Value;

/// Pure query callback stored alongside a Code workflow manifest.
pub type CodeQueryHandlerFn = for<'a> fn(CodeMessageContext<'a>) -> Result<Value, CodeError>;

/// Validates an update before the Host records its durable receipt.
pub type CodeUpdateValidatorFn = for<'a> fn(CodeMessageContext<'a>) -> Result<(), CodeError>;

/// Executes an admitted update and returns its result and optional snapshot changes.
pub type CodeUpdateHandlerFn =
    for<'a> fn(CodeMessageContext<'a>) -> Result<CodeMessageUpdate, CodeError>;

/// Validation and execution callbacks for a named Code update handler.
#[derive(Clone, Copy, Debug)]
pub struct CodeUpdateHandler {
    validate: CodeUpdateValidatorFn,
    execute: CodeUpdateHandlerFn,
}

impl CodeUpdateHandler {
    /// Creates a handler with separate pre-admission validation and post-admission execution.
    pub fn new(validate: CodeUpdateValidatorFn, execute: CodeUpdateHandlerFn) -> Self {
        Self { validate, execute }
    }
}

/// Read-only values available to a Code query or update callback.
#[derive(Clone, Copy, Debug)]
pub struct CodeMessageContext<'a> {
    snapshot: &'a DurableExecution,
    payload: &'a Value,
}

impl<'a> CodeMessageContext<'a> {
    /// Returns the message payload.
    pub fn payload(&self) -> &'a Value {
        self.payload
    }

    /// Returns the committed workflow event.
    pub fn event(&self) -> &'a Value {
        &self.snapshot.event
    }

    /// Returns the committed workflow context.
    pub fn context(&self) -> &'a Value {
        &self.snapshot.context
    }

    /// Returns the committed workflow variables.
    pub fn variables(&self) -> &'a Value {
        &self.snapshot.variables
    }

    /// Returns the committed workflow metadata.
    pub fn metadata(&self) -> &'a Value {
        &self.snapshot.metadata
    }
}

/// Result returned by a Code update callback.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CodeMessageUpdate {
    /// Value returned by `GetUpdateResult` after the handler completes.
    pub result: Value,
    /// Optional replacement event for the durable message snapshot.
    pub event: Option<Value>,
    /// Optional replacement context for the durable message snapshot.
    pub context: Option<Value>,
    /// Optional replacement variables for the durable message snapshot.
    pub variables: Option<Value>,
    /// Optional replacement metadata for the durable message snapshot.
    pub metadata: Option<Value>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct CodeMessageHandlers {
    entries: Vec<CodeMessageHandler>,
}

impl CodeMessageHandlers {
    pub(super) fn signal(&mut self, name: &'static str) {
        self.entries.push(CodeMessageHandler::Signal { name });
    }

    pub(super) fn query(&mut self, name: &'static str, handler: CodeQueryHandlerFn) {
        self.entries
            .push(CodeMessageHandler::Query { name, handler });
    }

    pub(super) fn update(&mut self, name: &'static str, handler: CodeUpdateHandler) {
        self.entries
            .push(CodeMessageHandler::Update { name, handler });
    }

    pub(super) fn manifest(&self) -> Vec<HandlerManifest> {
        self.entries
            .iter()
            .map(CodeMessageHandler::manifest)
            .collect()
    }

    pub(super) fn identity(&self) -> Vec<CodeMessageHandlerIdentity> {
        self.entries
            .iter()
            .map(CodeMessageHandler::identity)
            .collect()
    }

    pub(super) fn register(
        &self,
        registry: &mut HandlerRegistry,
        workflow_id: &str,
        version: &str,
    ) {
        for entry in &self.entries {
            let key = HandlerKey::new(workflow_id, version, entry.name());
            match entry {
                CodeMessageHandler::Signal { .. } => registry.register_signal(key),
                CodeMessageHandler::Query { handler, .. } => {
                    registry.register_query(key, RegisteredQueryHandler(*handler));
                }
                CodeMessageHandler::Update { handler, .. } => {
                    registry.register_update(key, RegisteredUpdateHandler(*handler));
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
enum CodeMessageHandler {
    Signal {
        name: &'static str,
    },
    Query {
        name: &'static str,
        handler: CodeQueryHandlerFn,
    },
    Update {
        name: &'static str,
        handler: CodeUpdateHandler,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CodeMessageHandlerIdentity {
    Signal,
    Query(usize),
    Update { validate: usize, execute: usize },
}

impl CodeMessageHandler {
    fn name(&self) -> &str {
        match self {
            Self::Signal { name } | Self::Query { name, .. } | Self::Update { name, .. } => name,
        }
    }

    fn manifest(&self) -> HandlerManifest {
        let kind = match self {
            Self::Signal { .. } => HandlerKind::Signal,
            Self::Query { .. } => HandlerKind::Query,
            Self::Update { .. } => HandlerKind::Update,
        };
        let concurrency = if matches!(self, Self::Query { .. }) {
            HandlerConcurrency::ReadOnly
        } else {
            HandlerConcurrency::PerKey
        };
        HandlerManifest {
            name: self.name().to_owned(),
            kind,
            input: json_payload_descriptor(),
            output: json_payload_descriptor(),
            concurrency,
        }
    }

    fn identity(&self) -> CodeMessageHandlerIdentity {
        match self {
            Self::Signal { .. } => CodeMessageHandlerIdentity::Signal,
            Self::Query { handler, .. } => CodeMessageHandlerIdentity::Query(*handler as usize),
            Self::Update { handler, .. } => CodeMessageHandlerIdentity::Update {
                validate: handler.validate as usize,
                execute: handler.execute as usize,
            },
        }
    }
}

fn json_payload_descriptor() -> PayloadDescriptor {
    PayloadDescriptor {
        content_type: "application/json".into(),
        schema: Default::default(),
    }
}

struct RegisteredQueryHandler(CodeQueryHandlerFn);

impl QueryHandler for RegisteredQueryHandler {
    fn execute(&self, snapshot: &DurableExecution, payload: &Value) -> Result<Value, CoreError> {
        (self.0)(CodeMessageContext { snapshot, payload }).map_err(|error| CoreError::Message {
            message: error.to_string(),
        })
    }
}

struct RegisteredUpdateHandler(CodeUpdateHandler);

impl UpdateHandler for RegisteredUpdateHandler {
    fn validate(&self, snapshot: &DurableExecution, payload: &Value) -> Result<(), CoreError> {
        (self.0.validate)(CodeMessageContext { snapshot, payload }).map_err(|error| {
            CoreError::Message {
                message: error.to_string(),
            }
        })
    }

    fn execute(
        &self,
        snapshot: &DurableExecution,
        payload: &Value,
    ) -> Result<UpdateCompletion, CoreError> {
        let update =
            (self.0.execute)(CodeMessageContext { snapshot, payload }).map_err(|error| {
                CoreError::Message {
                    message: error.to_string(),
                }
            })?;
        Ok(UpdateCompletion {
            result: Ok(update.result),
            event: update.event,
            context: update.context,
            variables: update.variables,
            metadata: update.metadata,
        })
    }
}
