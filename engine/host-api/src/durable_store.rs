use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::runtime::{Idempotency, RequestFingerprint};
use crate::durable_record::DurableExecution;
use crate::durable_signals::{
    SignalReceipt, SignalRequest, UpdateCompletion, UpdateReceipt, UpdateRequest, UpdateResult,
};
use crate::durable_types::{
    ChildWorkflowRequest, ContinueAsNewRequest, DurableCheckpoint, DurableControlEvent,
    DurableControlMessage, DurableInvocationReceipt, HeartbeatReceipt, HeartbeatRequest,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};

#[async_trait]
pub trait DurableExecutionStore: Send + Sync {
    async fn durable_create(
        &self,
        context: &NodeContext,
        execution: DurableExecution,
        idempotency: Idempotency,
        fingerprint: Option<RequestFingerprint>,
    ) -> Result<DurableInvocationReceipt, CoreError>;

    async fn durable_load(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<DurableExecution>, CoreError>;

    async fn durable_migrate(
        &self,
        _context: &NodeContext,
        _execution: DurableExecution,
        _expected_revision: u64,
    ) -> Result<DurableExecution, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "durable schema migration".into(),
        })
    }

    async fn durable_load_checkpoint(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        invocation_id: &str,
    ) -> Result<Option<DurableCheckpoint>, CoreError> {
        Ok(self
            .durable_load(context, execution)
            .await?
            .and_then(|record| record.checkpoint(invocation_id)))
    }

    async fn durable_drain_control_outbox(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlMessage>, CoreError>;

    async fn durable_control_events(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlEvent>, CoreError> {
        Ok(self
            .durable_load(context, execution)
            .await?
            .map(|record| record.control_events)
            .unwrap_or_default())
    }

    async fn durable_signal(
        &self,
        context: &NodeContext,
        request: SignalRequest,
        max_inbox: usize,
    ) -> Result<SignalReceipt, CoreError>;

    async fn durable_accept_update(
        &self,
        context: &NodeContext,
        request: UpdateRequest,
    ) -> Result<UpdateReceipt, CoreError>;

    async fn durable_complete_update(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        update_id: &str,
        completion: UpdateCompletion,
    ) -> Result<UpdateResult, CoreError>;

    async fn durable_record_heartbeat(
        &self,
        context: &NodeContext,
        request: HeartbeatRequest,
        checkpoint: Option<DurableCheckpoint>,
    ) -> Result<HeartbeatReceipt, CoreError>;

    async fn durable_start_child(
        &self,
        context: &NodeContext,
        request: ChildWorkflowRequest,
    ) -> Result<DurableExecution, CoreError>;

    async fn durable_continue_as_new(
        &self,
        context: &NodeContext,
        request: ContinueAsNewRequest,
    ) -> Result<DurableExecution, CoreError>;

    async fn durable_close_children(
        &self,
        context: &NodeContext,
        parent: &ExecutionRef,
        terminal_status: &str,
    ) -> Result<usize, CoreError>;

    async fn durable_schedule_occurrence(
        &self,
        context: &NodeContext,
        schedule_id: &str,
        occurrence_at: DateTime<Utc>,
    ) -> Result<bool, CoreError>;

    async fn durable_start_scheduled(
        &self,
        context: &NodeContext,
        schedule_id: &str,
        occurrence_at: DateTime<Utc>,
        execution: DurableExecution,
    ) -> Result<Option<DurableExecution>, CoreError>;
}
