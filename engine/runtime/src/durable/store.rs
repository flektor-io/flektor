use std::time::Duration;

use crate::contracts::durable_record::DurableExecution;
use crate::contracts::durable_signals::{
    QueryRequest, SignalReceipt, SignalRequest, UpdateReceipt, UpdateRequest, UpdateResult,
};
use crate::contracts::durable_types::{
    ChildWorkflowRequest, ContinueAsNewRequest, DurableCheckpoint, DurableControlEvent,
    DurableControlMessage, HeartbeatReceipt, HeartbeatRequest, InvocationOutput, InvocationRequest,
    OutputState,
};
use crate::contracts::ports::InvocationReceipt;
use crate::domain::context::{ExecutionRef, InvocationTarget, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::runtime::IdempotencyKey;
use crate::durable::schedule::{ScheduleDefinition, ScheduleOccurrence};
use async_trait::async_trait;
use serde_json::Value;

#[async_trait]
pub trait InvocationPort: Send + Sync {
    async fn send(
        &self,
        ctx: &NodeContext,
        request: InvocationRequest,
    ) -> Result<InvocationReceipt, CoreError>;

    async fn attach(
        &self,
        ctx: &NodeContext,
        execution: &ExecutionRef,
        timeout: Option<Duration>,
    ) -> Result<InvocationOutput, CoreError>;

    async fn output(
        &self,
        ctx: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<OutputState, CoreError>;

    async fn lookup(
        &self,
        ctx: &NodeContext,
        target: &InvocationTarget,
        key: &IdempotencyKey,
    ) -> Result<Option<ExecutionRef>, CoreError>;
}

pub use crate::contracts::durable_store::DurableExecutionStore;

#[async_trait]
pub trait ExecutionCommandPort: Send + Sync {
    async fn signal(&self, request: SignalRequest) -> Result<SignalReceipt, CoreError>;
    async fn query(&self, request: QueryRequest) -> Result<Value, CoreError>;
    async fn update(&self, request: UpdateRequest) -> Result<UpdateReceipt, CoreError>;
    async fn update_result(
        &self,
        execution: &ExecutionRef,
        update_id: &str,
    ) -> Result<Option<UpdateResult>, CoreError>;
    async fn checkpoint(
        &self,
        execution: &ExecutionRef,
        invocation_id: &str,
    ) -> Result<Option<DurableCheckpoint>, CoreError>;
    async fn drain_control_outbox(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlMessage>, CoreError>;
    async fn control_events(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlEvent>, CoreError>;
    async fn record_heartbeat(
        &self,
        request: HeartbeatRequest,
    ) -> Result<HeartbeatReceipt, CoreError>;
    async fn start_child(
        &self,
        request: ChildWorkflowRequest,
    ) -> Result<DurableExecution, CoreError>;
    async fn continue_as_new(
        &self,
        request: ContinueAsNewRequest,
    ) -> Result<DurableExecution, CoreError>;
    async fn close_children(
        &self,
        parent: &ExecutionRef,
        terminal_status: &str,
    ) -> Result<usize, CoreError>;
    async fn schedule_occurrence(
        &self,
        schedule: ScheduleDefinition,
        occurrence: ScheduleOccurrence,
    ) -> Result<bool, CoreError>;
    async fn start_scheduled(
        &self,
        schedule: ScheduleDefinition,
        occurrence: ScheduleOccurrence,
        execution: DurableExecution,
    ) -> Result<Option<DurableExecution>, CoreError>;
}
