//! Public workflow-authoring facade.
//!
//! Implementation fragments live in focused files, while `include!` keeps the
//! public item paths rooted at `flektor_sdk::authoring` for API compatibility.

use serde::{Deserialize, Serialize};
use serde_json::{Value, from_str};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::Ordering;

use crate::authoring_semantic;
use flektor_contracts::domain::context::{
    EntityAccess, EntityKey, InvocationTarget, ProductScope, ProfileSelector, Scope, WorkerSelector,
};
use flektor_contracts::domain::entity::{
    EntityDefinition, EntityDefinitionError, EntityHandlerDefinition, EntityRegistration,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::node::{
    Breakpoint, BreakpointMode, FlowControl as AuthoringFlowControl, NodeDispatch, NodeDispatchMode,
};
use flektor_contracts::domain::node::{
    CachePolicy, CircuitBreakerPolicy, OnBudgetExhausted, OnFailure, OnSkip, RepeatPolicy,
    RetryPolicy, SimulationConfig,
};
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    AllEndpoints, AnyEndpoints, CompletionPolicy, DEFAULT_MAX_DEFER_FAN_OUT,
    DeferRunOn as EngineDeferRunOn, DeferSpec as EngineDeferSpec, DefinitionProvenance, Edge,
    EdgeOutcome, EdgeSelection, Endpoint, EventCatalog, EventSchema, NodeRef, SourceBinding,
    SourceBindingTarget, ToolPin, ValueExpression,
};
use flektor_contracts::ports::EffectClass;
use flektor_contracts::telemetry::WorkflowMetricsBudgets;
use flektor_core::application::semantic::{
    AUTHORING_API_VERSION, AuthoringConverter, AuthoringDiagnostic, AuthoringDiagnosticSeverity,
    AuthoringNode, AuthoringWorkflow, DocumentInclude, IncludeSection, OperationCatalog,
    ResourceLimits, WorkflowMetadata,
};
use flektor_core::application::workflow_metrics::WorkflowMetricPlan;
use flektor_core::expressions::{AtReference, Path, ReferenceKind, ValueExpr, ValueExprError};

pub use flektor_contracts::domain::workflow::EdgeErrorFilter;
pub use flektor_contracts::domain::workflow::{
    NodeTracePolicy, TraceCaptureSelection, TraceValuePolicy, WorkflowCircuitBreakerFailurePolicy,
    WorkflowCircuitBreakerOpenPolicy, WorkflowCircuitBreakerPolicy,
    WorkflowCircuitBreakerRecoveryPolicy, WorkflowCircuitBreakerStoreErrorPolicy, WorkflowPolicies,
    WorkflowTraceCapture, WorkflowTracePolicy,
};

mod profile;
mod semantic;

pub use flektor_contracts::domain::workflow::WorkflowFunction;
pub use flektor_contracts::telemetry::{
    BuiltInFamily, CustomMetric, CustomMetricKind, Dimension, MetricsPolicy, NodeMetricsPolicy,
    OpenDimension,
};
#[cfg(feature = "protocol")]
pub use profile::AuthoringProfileBuildOptions;
pub use profile::{
    AuthoringEgressProfile, AuthoringMessagingProfile, AuthoringProfile,
    AuthoringProfileBuildError, AuthoringProfileBuilder, AuthoringProfileLimits,
};
pub use semantic::ValidationLevel;

include!("interning.rs");
include!("conditions.rs");
include!("diagnostics.rs");
include!("observability.rs");
include!("defers.rs");
include!("comparison.rs");
include!("node.rs");
include!("workflow.rs");

#[cfg(test)]
#[cfg(feature = "runtime")]
mod tests;
