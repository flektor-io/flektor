//! Authoring-time semantic compilation and deterministic execution kernels.
//!
//! This layer translates declarative workflow material into semantic
//! operations and bounded execution structures; it performs no external I/O.

pub mod authoring;
pub mod catalog;
mod compiler;
pub mod contracts;
pub mod explain;
mod extensions;
mod from_authoring;
mod host;
mod kernel;

pub use authoring::{
    AUTHORING_API_VERSION, AuthoringDiagnostic, AuthoringDiagnosticSeverity, AuthoringFragment,
    AuthoringNode, AuthoringWorkflow, DocumentInclude, GUARDRAIL_RULE_SET, GraphCompactionAnalysis,
    GraphCompactionSummary, GraphCompactionWarning, IncludeSection, RetryPolicyOverrides,
    RetrySelection, WorkflowMetadata, is_supported_authoring_api_version,
};
pub use catalog::{OperationCatalog, OperationEntry, OperationLimits};
pub use compiler::{CompiledNode, CompiledWorkflow, NodeId, SemanticCompiler};
pub use contracts::{LimitViolation, ResourceLimits};
pub use explain::{Explain, ExplainLevel, ExplainNode, ExplainService};
pub use extensions::{
    ExtensionExecutor, ExtensionFailure, ExtensionManifest, ExtensionOutcome, ExtensionRequest,
    ExtensionResolver, ExtensionService, InMemoryExtensionResolver, OperationManifest,
};
pub use from_authoring::AuthoringConverter;
pub use host::HostRuntime;
pub use kernel::{
    AppendResult, CommandEnvelope, Decision, EffectDispatchError, EffectDispatcher, EffectIntent,
    ExecutionCommand, ExecutionJournal, ExecutionJournalError, ExecutionState, Fact, FactEnvelope,
    InMemoryEffectDispatcher, InMemoryJournal, JournalSlice, Kernel, KernelInvocationFailure,
    KernelRejection, Snapshot,
};
