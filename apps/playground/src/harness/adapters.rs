use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{
    DecisionTracePort, LogRecord, LogSink, MetricRecord, MetricsSink, RuntimeEvent,
    RuntimeEventSink,
};
use flektor_contracts::telemetry::DecisionTraceEvent;

#[derive(Clone, Default)]
pub struct InMemoryObservabilitySink {
    pub logs: Arc<Mutex<Vec<LogRecord>>>,
    pub events: Arc<Mutex<Vec<RuntimeEvent>>>,
    pub metrics: Arc<Mutex<Vec<MetricRecord>>>,
    pub decisions: Arc<Mutex<Vec<DecisionTraceEvent>>>,
}

#[async_trait]
impl LogSink for InMemoryObservabilitySink {
    async fn emit(&self, _context: &NodeContext, record: LogRecord) -> Result<(), CoreError> {
        self.logs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(record);
        Ok(())
    }
}

#[async_trait]
impl RuntimeEventSink for InMemoryObservabilitySink {
    async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
        Ok(())
    }
}

#[async_trait]
impl MetricsSink for InMemoryObservabilitySink {
    async fn emit(&self, _context: &NodeContext, record: MetricRecord) -> Result<(), CoreError> {
        self.metrics
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(record);
        Ok(())
    }
}

#[async_trait]
impl DecisionTracePort for InMemoryObservabilitySink {
    async fn emit(
        &self,
        _context: &NodeContext,
        event: DecisionTraceEvent,
    ) -> Result<(), CoreError> {
        self.decisions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
        Ok(())
    }
}
