#![allow(clippy::duplicate_mod, clippy::module_inception)]

//! Optional durable Code authoring and worker support.
//!
//! [`host::CodeWorkflowDefinition::builder`] declares an async durable code-workflow
//! entrypoint with explicit identity, version, entrypoint name, boundaries, and capabilities.
//! The entrypoint function accepts `ctx: &mut CodeContext` followed by JSON input and
//! returns a boxed `Send` future.

pub mod shared_core;

mod code_contracts;
mod code_host;
mod code_runtime;
pub(crate) mod manifest;

/// Host-side integration for registering and running Code workflows.
pub mod host {
    pub use crate::code::code_host::{
        CodeEntrypointFn, CodeEntrypointFuture, CodeMessageContext, CodeMessageUpdate,
        CodeQueryHandlerFn, CodeUpdateHandler, CodeUpdateHandlerFn, CodeUpdateValidatorFn,
        CodeWorkerAdapter, CodeWorkerError, CodeWorkerRegistry, CodeWorkflowArtifact,
        CodeWorkflowBuilder, CodeWorkflowDefinition, CodeWorkflowDescriptor,
        CodeWorkflowEntryPoint, CodeWorkflowRegistration, workflow_extension,
    };
}

pub mod runtime {
    pub use crate::code::code_runtime::*;
}

pub use code_contracts::*;
pub use code_host::{
    CodeMessageContext, CodeMessageUpdate, CodeQueryHandlerFn, CodeUpdateHandler,
    CodeUpdateHandlerFn, CodeUpdateValidatorFn,
};
pub use flektor_contracts::domain::workflow::{DefinitionDigest, WorkflowRef};
pub use manifest::{
    CodeWorkflowManifest, HandlerConcurrency, HandlerKind, HandlerManifest, PayloadDescriptor,
    SdkIdentity,
};
