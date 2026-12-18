pub mod facts;
mod sampling;
mod spans;
mod workflow_metrics;
pub use crate::contracts::telemetry::metrics;
pub use crate::contracts::telemetry::{Metrics, QueueTiming};
pub use crate::domain::runtime::{TraceContext, TraceError, TraceParent};

pub(crate) use sampling::SamplingState;
pub(crate) use spans::emit_activity_attempt_span;

pub mod trace {
    pub use crate::domain::runtime::{TraceContext, TraceError, TraceParent};
}

pub mod decision {
    pub use crate::contracts::telemetry::{
        DECISION_TRACE_EVENT_TYPE, DecisionTraceConfig, DecisionTraceEvent, DecisionTraceLevel,
        DecisionTraceLimits,
    };
}
mod completion;
pub(crate) use completion::{
    record_node_completion, record_node_skipped, record_workflow_completion,
};

pub(crate) use workflow_metrics::WorkflowMetricsState;
