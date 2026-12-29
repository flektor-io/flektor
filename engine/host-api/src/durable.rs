use crate::domain::context::ExecutionRef;
use crate::domain::error::CoreError;
use async_trait::async_trait;

use crate::durable_signals::{
    QueryRequest, QueryResult, SignalReceipt, SignalRequest, UpdateReceipt, UpdateRequest,
    UpdateResult,
};
use crate::durable_types::{
    ContinueAsNewRequest, DurableCheckpoint, DurableControlEvent, DurableControlMessage,
    HeartbeatReceipt, HeartbeatRequest,
};
#[async_trait]
pub trait ExecutionCommandPort: Send + Sync {
    async fn signal(&self, request: SignalRequest) -> Result<SignalReceipt, CoreError>;
    async fn query(&self, request: QueryRequest) -> Result<QueryResult, CoreError>;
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
    async fn continue_as_new(
        &self,
        request: ContinueAsNewRequest,
    ) -> Result<ExecutionRef, CoreError>;
}

pub trait InvocationPort: Send + Sync {}
