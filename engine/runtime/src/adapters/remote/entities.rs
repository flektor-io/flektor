//! Remote entities port implementations.

use crate::adapters::remote::wire::{from_value, invoke, invoke_unit};
use crate::adapters::remote::{
    RemoteEntityCommandOutboxPort, RemoteEntityHandlerPort, RemoteEntityInboxPort,
    RemoteEntityInvocationPort, RemoteEntityStorePort,
};

use crate::contracts::entity::{
    CommandCompletion, CommandReceipt, EntityCommand, EntityCommandOutboxPort, EntityCommit,
    EntityInboxPort, EntityLock, EntityLockRenewal, EntityLockRequest, EntityMutation,
    EntityOutboxDeliveryToken, EntityState, InboxStats, LeasedCommand, LeasedEntityCommandEvent,
    RetryDecision,
};
use crate::contracts::ports::{
    EntityHandlerPort, EntityInvocationPort, EntityInvocationReceipt, EntityInvocationRequest,
    EntityInvocationResult, EntityStorePort,
};
use crate::domain::context::{EntityRef, ExecutionRef, InvocationTarget, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{ErrorEvent, FencingToken, StateCommit};
use crate::domain::utils::JsonMap;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::time::Duration;

#[async_trait]
impl EntityStorePort for RemoteEntityStorePort {
    async fn load(
        &self,
        context: &NodeContext,
        entity: &EntityRef,
    ) -> Result<Option<EntityState>, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityStorePort",
            "load",
            json!([entity]),
        )
        .await
        .and_then(from_value)
    }

    async fn acquire(
        &self,
        context: &NodeContext,
        request: EntityLockRequest,
    ) -> Result<Option<EntityLock>, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityStorePort",
            "acquire",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }

    async fn renew(
        &self,
        context: &NodeContext,
        request: EntityLockRenewal,
    ) -> Result<Option<EntityLock>, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityStorePort",
            "renew",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }

    async fn release(
        &self,
        context: &NodeContext,
        entity: &EntityRef,
        token: &FencingToken,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "entityStorePort",
            "release",
            json!([entity, token]),
        )
        .await
    }

    async fn commit(
        &self,
        context: &NodeContext,
        mutation: EntityMutation,
    ) -> Result<EntityCommit, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityStorePort",
            "commit",
            json!([mutation]),
        )
        .await
        .and_then(from_value)
    }

    async fn read(
        &self,
        context: &NodeContext,
        entity: &EntityRef,
    ) -> Result<Option<(JsonMap, i64)>, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityStorePort",
            "read",
            json!([entity]),
        )
        .await
        .and_then(from_value)
    }
}

#[async_trait]
impl EntityInboxPort for RemoteEntityInboxPort {
    async fn enqueue(
        &self,
        context: &NodeContext,
        command: EntityCommand,
    ) -> Result<CommandReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityInboxPort",
            "enqueue",
            json!([command]),
        )
        .await
        .and_then(from_value)
    }

    async fn lookup(
        &self,
        context: &NodeContext,
        entity: &EntityRef,
        command_id: &str,
    ) -> Result<Option<CommandReceipt>, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityInboxPort",
            "lookup",
            json!([entity, command_id]),
        )
        .await
        .and_then(from_value)
    }

    async fn claim(
        &self,
        context: &NodeContext,
        entity: &EntityRef,
        command_id: &str,
        holder: &str,
        lease: Duration,
    ) -> Result<Option<LeasedCommand>, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityInboxPort",
            "claim",
            json!([entity, command_id, holder, lease.as_millis()]),
        )
        .await
        .and_then(from_value)
    }

    async fn next(
        &self,
        context: &NodeContext,
        entity: &EntityRef,
        holder: &str,
        lease: Duration,
    ) -> Result<Option<LeasedCommand>, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityInboxPort",
            "next",
            json!([entity, holder, lease.as_millis()]),
        )
        .await
        .and_then(from_value)
    }

    async fn complete(
        &self,
        context: &NodeContext,
        completion: CommandCompletion,
    ) -> Result<StateCommit, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityInboxPort",
            "complete",
            json!([completion]),
        )
        .await
        .and_then(from_value)
    }

    async fn fail(
        &self,
        context: &NodeContext,
        command_id: &str,
        error: ErrorEvent,
        retry: RetryDecision,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "entityInboxPort",
            "fail",
            json!([command_id, error, retry]),
        )
        .await
    }

    async fn cancel(
        &self,
        context: &NodeContext,
        command_id: &str,
        reason: &str,
    ) -> Result<bool, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityInboxPort",
            "cancel",
            json!([command_id, reason]),
        )
        .await
        .and_then(from_value)
    }

    async fn stats(
        &self,
        context: &NodeContext,
        entity: &EntityRef,
    ) -> Result<InboxStats, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityInboxPort",
            "stats",
            json!([entity]),
        )
        .await
        .and_then(from_value)
    }
}

#[async_trait]
impl EntityCommandOutboxPort for RemoteEntityCommandOutboxPort {
    async fn lease_outbox(
        &self,
        context: &NodeContext,
        consumer_id: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<LeasedEntityCommandEvent>, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityCommandOutboxPort",
            "leaseOutbox",
            json!([consumer_id, lease.as_millis(), limit]),
        )
        .await
        .and_then(from_value)
    }

    async fn ack_outbox(
        &self,
        context: &NodeContext,
        event_id: &str,
        delivery_token: EntityOutboxDeliveryToken,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "entityCommandOutboxPort",
            "ackOutbox",
            json!([event_id, delivery_token]),
        )
        .await
    }
}

#[async_trait]
impl EntityInvocationPort for RemoteEntityInvocationPort {
    async fn invoke(
        &self,
        context: &NodeContext,
        target: &InvocationTarget,
        input: Value,
        execution: ExecutionRef,
        invocation_id: String,
    ) -> Result<EntityInvocationReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityInvocationPort",
            "invoke",
            json!([target, input, execution, invocation_id]),
        )
        .await
        .and_then(from_value)
    }
}

#[async_trait]
impl EntityHandlerPort for RemoteEntityHandlerPort {
    async fn invoke(
        &self,
        context: &NodeContext,
        request: EntityInvocationRequest,
    ) -> Result<EntityInvocationResult, CoreError> {
        invoke(
            &self.transport,
            context,
            "entityHandlerPort",
            "invoke",
            json!([request]),
        )
        .await
        .and_then(from_value)
    }
}
