//! Host-free execution of the versioned Flektor kernel workflow profile.
//!
//! The kernel delegates external operations to its caller and drives the same
//! application planner and pure node executors used by the full runtime.

#[allow(unused_imports)]
use crate::expressions::*;

mod profile;
mod run;
#[cfg(feature = "kernel-bindings")]
pub mod wasm_binding;

#[allow(unused_imports)]
pub(crate) use crate::expressions;
pub use crate::expressions::FunctionFailure;
pub use flektor_contracts::domain::utils::JsonMap;
pub use flektor_contracts::domain::workflow::{NodeStatus, WorkflowFunction, WorkflowStatus};
pub use flektor_contracts::ports::{EffectClass, EffectDeclaration, OperatorDescriptor};
pub use profile::{KernelDefinition, KernelProfile};
pub use run::{
    CallResult, HandlerRegistry, KernelCancellation, KernelFailure, KernelInspection, KernelLimits,
    KernelRun, KernelRunnerOptions, KernelStep, OperationHandler, PendingCall, RunOptions,
    run_to_completion, run_to_completion_with_cancellation,
};

use thiserror::Error;

/// Stable, redacted errors returned by the kernel API.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum KernelError {
    /// The document uses a feature outside the selected profile.
    #[error("unsupported kernel feature at {path}")]
    UnsupportedFeature {
        /// JSON path of the rejected workflow feature.
        path: String,
        /// Redacted explanation of the profile restriction.
        reason: String,
    },
    /// The workflow document could not be parsed or validated.
    #[error("kernel workflow definition is invalid")]
    InvalidDefinition,
    /// The application operation catalog is invalid.
    #[error("kernel operation catalog is invalid")]
    CatalogInvalid,
    /// An application function registration is invalid or duplicated.
    #[error("kernel application function registration is invalid")]
    FunctionRegistrationInvalid,
    /// A definition declares a function not registered with the matching version and arity.
    #[error("application expression function is not registered")]
    FunctionUnregistered,
    /// An expression function call has a different arity than its declaration.
    #[error("application expression function arity does not match its declaration")]
    FunctionArity,
    /// A registered application function returned a stable failure code.
    #[error("application expression function failed")]
    FunctionFailed {
        /// Application-stable failure code, when supplied.
        code: String,
    },
    /// No application handler was registered for a required operation.
    #[error("kernel application handler is not registered")]
    MissingHandler,
    /// The run input did not satisfy the profile input contract.
    #[error("kernel workflow input is invalid")]
    InvalidInput,
    /// An operation output did not satisfy the profile output contract.
    #[error("kernel operation output is invalid")]
    InvalidOutput,
    /// The application supplied an invalid or unassigned execution ID.
    #[error("kernel execution ID is invalid")]
    InvalidExecutionId,
    /// A configured resource limit is zero.
    #[error("kernel limit {0} must be greater than zero")]
    InvalidLimit(&'static str),
    /// A bounded kernel resource was exhausted.
    #[error("kernel {0} limit exceeded")]
    LimitExceeded(&'static str),
    /// A call ID is not outstanding in this run.
    #[error("kernel call ID is unknown")]
    UnknownCall,
    /// A result was submitted more than once for the same call ID.
    #[error("kernel call was already completed")]
    DuplicateCompletion,
    /// A result arrived after its call or run was invalidated.
    #[error("kernel call result arrived after the run advanced")]
    LateCompletion,
    /// Caller supplied time moved backwards.
    #[error("kernel time cannot move backwards")]
    NonMonotonicTime,
    /// The caller attempted to advance a terminal run.
    #[error("kernel run is terminal")]
    RunTerminal,
    /// The shared planner rejected a transition.
    #[error("kernel workflow transition failed")]
    InvalidTransition,
}

impl KernelError {
    /// Returns the stable diagnostic code associated with this error.
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnsupportedFeature { .. } => "FLEKTOR.KERNEL.UNSUPPORTED_FEATURE",
            Self::InvalidDefinition => "FLEKTOR.KERNEL.INVALID_DEFINITION",
            Self::CatalogInvalid => "FLEKTOR.KERNEL.CATALOG_INVALID",
            Self::FunctionRegistrationInvalid => "FLEKTOR.KERNEL.FUNCTION_REGISTRATION_INVALID",
            Self::FunctionUnregistered => "FLEKTOR.EXPR.FUNCTION_UNREGISTERED",
            Self::FunctionArity => "FLEKTOR.EXPR.FUNCTION_ARITY",
            Self::FunctionFailed { .. } => "FLEKTOR.EXPR.FUNCTION_FAILED",
            Self::MissingHandler => "FLEKTOR.KERNEL.HANDLER_MISSING",
            Self::InvalidInput => "FLEKTOR.KERNEL.INVALID_INPUT",
            Self::InvalidOutput => "FLEKTOR.KERNEL.INVALID_OUTPUT",
            Self::InvalidExecutionId => "FLEKTOR.KERNEL.INVALID_EXECUTION_ID",
            Self::InvalidLimit(_) => "FLEKTOR.KERNEL.INVALID_LIMIT",
            Self::LimitExceeded(_) => "FLEKTOR.KERNEL.LIMIT_EXCEEDED",
            Self::UnknownCall => "FLEKTOR.KERNEL.CALL_UNKNOWN",
            Self::DuplicateCompletion => "FLEKTOR.KERNEL.CALL_DUPLICATE",
            Self::LateCompletion => "FLEKTOR.KERNEL.CALL_LATE",
            Self::NonMonotonicTime => "FLEKTOR.KERNEL.TIME_NON_MONOTONIC",
            Self::RunTerminal => "FLEKTOR.KERNEL.RUN_TERMINAL",
            Self::InvalidTransition => "FLEKTOR.KERNEL.TRANSITION_FAILED",
        }
    }

    /// Returns an application-supplied stable function code when one is available.
    pub fn diagnostic_code(&self) -> &str {
        match self {
            Self::FunctionFailed { code } => function_diagnostic_code(code),
            _ => self.code(),
        }
    }

    pub(crate) fn unsupported(path: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::UnsupportedFeature {
            path: path.into(),
            reason: reason.into(),
        }
    }
}

fn is_stable_function_code(code: &str) -> bool {
    let mut characters = code.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_uppercase())
        && characters.all(|character| {
            character.is_ascii_uppercase()
                || character.is_ascii_digit()
                || matches!(character, '_' | '.')
        })
}

fn function_diagnostic_code(code: &str) -> &str {
    match code {
        "FUNCTION_FAILED" => "FLEKTOR.EXPR.FUNCTION_FAILED",
        "FUNCTION_UNREGISTERED" => "FLEKTOR.EXPR.FUNCTION_UNREGISTERED",
        "FUNCTION_ARGUMENT_SCHEMA_INVALID" => "FLEKTOR.EXPR.FUNCTION_ARGUMENT_SCHEMA_INVALID",
        "FUNCTION_RESULT_SCHEMA_INVALID" => "FLEKTOR.EXPR.FUNCTION_RESULT_SCHEMA_INVALID",
        _ if is_stable_function_code(code) => code,
        _ => "FLEKTOR.EXPR.FUNCTION_FAILED",
    }
}
