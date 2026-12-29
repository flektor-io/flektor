//! Remote commands port implementations.

use crate::adapters::remote::wire::{from_value, invoke, invoke_unit};
use crate::adapters::remote::{RemoteExecutionCommandPort, RemoteInvocationPort, RemoteLockPort};

use crate::contracts::durable::{ExecutionCommandPort, InvocationPort};
use crate::contracts::durable_signals::{
    QueryRequest, QueryResult, SignalReceipt, SignalRequest, UpdateReceipt, UpdateRequest,
    UpdateResult,
};
use crate::contracts::durable_types::{
    ContinueAsNewRequest, DurableCheckpoint, DurableControlEvent, DurableControlMessage,
    HeartbeatReceipt, HeartbeatRequest,
};
use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{LockAcquireRequest, LockAcquireResult, LockPort};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::FencingToken;
use async_trait::async_trait;
use serde_json::json;
use std::sync::Arc;

impl InvocationPort for RemoteInvocationPort {}

impl RemoteInvocationPort {
    pub fn transport(&self) -> Arc<dyn PortBridgeTransport> {
        self.transport.clone()
    }
}

#[async_trait]
impl ExecutionCommandPort for RemoteExecutionCommandPort {
    async fn signal(&self, request: SignalRequest) -> Result<SignalReceipt, CoreError> {
        invoke(
            &self.transport,
            &NodeContext::new(),
            "executionCommandPort",
            "signal",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }

    async fn query(&self, request: QueryRequest) -> Result<QueryResult, CoreError> {
        invoke(
            &self.transport,
            &NodeContext::new(),
            "executionCommandPort",
            "query",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }

    async fn update(&self, request: UpdateRequest) -> Result<UpdateReceipt, CoreError> {
        invoke(
            &self.transport,
            &NodeContext::new(),
            "executionCommandPort",
            "update",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }

    async fn update_result(
        &self,
        execution: &ExecutionRef,
        update_id: &str,
    ) -> Result<Option<UpdateResult>, CoreError> {
        invoke(
            &self.transport,
            &NodeContext::new(),
            "executionCommandPort",
            "updateResult",
            json!([execution, update_id]),
        )
        .await
        .and_then(from_value)
    }

    async fn checkpoint(
        &self,
        execution: &ExecutionRef,
        invocation_id: &str,
    ) -> Result<Option<DurableCheckpoint>, CoreError> {
        invoke(
            &self.transport,
            &NodeContext::new(),
            "executionCommandPort",
            "checkpoint",
            json!([execution, invocation_id]),
        )
        .await
        .and_then(from_value)
    }

    async fn drain_control_outbox(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlMessage>, CoreError> {
        invoke(
            &self.transport,
            &NodeContext::new(),
            "executionCommandPort",
            "drainControlOutbox",
            json!([execution]),
        )
        .await
        .and_then(from_value)
    }

    async fn control_events(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlEvent>, CoreError> {
        invoke(
            &self.transport,
            &NodeContext::new(),
            "executionCommandPort",
            "controlEvents",
            json!([execution]),
        )
        .await
        .and_then(from_value)
    }

    async fn record_heartbeat(
        &self,
        request: HeartbeatRequest,
    ) -> Result<HeartbeatReceipt, CoreError> {
        invoke(
            &self.transport,
            &NodeContext::new(),
            "executionCommandPort",
            "recordHeartbeat",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }

    async fn continue_as_new(
        &self,
        request: ContinueAsNewRequest,
    ) -> Result<ExecutionRef, CoreError> {
        invoke(
            &self.transport,
            &NodeContext::new(),
            "executionCommandPort",
            "continueAsNew",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }
}

#[async_trait]
impl LockPort for RemoteLockPort {
    async fn acquire_or_wait(
        &self,
        context: &NodeContext,
        request: LockAcquireRequest,
    ) -> Result<LockAcquireResult, CoreError> {
        invoke(
            &self.transport,
            context,
            "lockPort",
            "acquireOrWait",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }

    async fn release(
        &self,
        context: &NodeContext,
        lock_key: &str,
        owner_token: &str,
        fencing_token: &FencingToken,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "lockPort",
            "release",
            json!([lock_key, owner_token, fencing_token]),
        )
        .await
    }

    async fn release_owner(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<usize, CoreError> {
        invoke(
            &self.transport,
            context,
            "lockPort",
            "releaseOwner",
            json!([execution]),
        )
        .await
        .and_then(from_value)
    }

    async fn cancel_wait(&self, context: &NodeContext, wait_id: &str) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "lockPort",
            "cancelWait",
            json!([wait_id]),
        )
        .await
    }
}
