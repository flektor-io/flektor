use std::sync::Arc;

use crate::contracts::ports::{
    DecisionTracePort, LogSink, MetricsSink, RuntimeEventSink, TelemetrySpanSink,
};

#[derive(Clone, Default)]
pub struct ObservabilityBundle {
    pub logs: Option<Arc<dyn LogSink>>,
    pub events: Option<Arc<dyn RuntimeEventSink>>,
    pub spans: Option<Arc<dyn TelemetrySpanSink>>,
    pub decisions: Option<Arc<dyn DecisionTracePort>>,
    pub metrics: Option<Arc<dyn MetricsSink>>,
}

impl ObservabilityBundle {
    pub fn new(
        logs: Option<Arc<dyn LogSink>>,
        events: Option<Arc<dyn RuntimeEventSink>>,
        decisions: Option<Arc<dyn DecisionTracePort>>,
        metrics: Option<Arc<dyn MetricsSink>>,
    ) -> Self {
        Self {
            logs,
            events,
            spans: None,
            decisions,
            metrics,
        }
    }
}
