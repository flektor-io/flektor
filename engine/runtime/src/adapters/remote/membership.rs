//! Remote membership port implementations.

use crate::adapters::remote::RemoteEngineMembershipPort;
use crate::adapters::remote::wire::{decode_engine_membership, invoke_engine_membership};

use crate::contracts::ports::{
    EngineActivation, EngineDescriptor, EngineDrainRequest, EngineHeartbeat, EngineLease,
    EngineMembershipError, EngineMembershipPort, EngineMembershipQuery, EngineRegistration,
    EngineTermination, ExpiredEngineLease,
};
use crate::domain::context::NodeContext;
use async_trait::async_trait;
use serde_json::json;

#[async_trait]
impl EngineMembershipPort for RemoteEngineMembershipPort {
    async fn register(
        &self,
        context: &NodeContext,
        registration: EngineRegistration,
    ) -> Result<EngineLease, EngineMembershipError> {
        decode_engine_membership(
            invoke_engine_membership(&self.transport, context, "register", json!([registration]))
                .await?,
        )
    }

    async fn activate(
        &self,
        context: &NodeContext,
        activation: EngineActivation,
    ) -> Result<EngineLease, EngineMembershipError> {
        decode_engine_membership(
            invoke_engine_membership(&self.transport, context, "activate", json!([activation]))
                .await?,
        )
    }

    async fn heartbeat(
        &self,
        context: &NodeContext,
        heartbeat: EngineHeartbeat,
    ) -> Result<EngineLease, EngineMembershipError> {
        decode_engine_membership(
            invoke_engine_membership(&self.transport, context, "heartbeat", json!([heartbeat]))
                .await?,
        )
    }

    async fn begin_drain(
        &self,
        context: &NodeContext,
        request: EngineDrainRequest,
    ) -> Result<EngineLease, EngineMembershipError> {
        decode_engine_membership(
            invoke_engine_membership(&self.transport, context, "beginDrain", json!([request]))
                .await?,
        )
    }

    async fn terminate(
        &self,
        context: &NodeContext,
        termination: EngineTermination,
    ) -> Result<EngineLease, EngineMembershipError> {
        decode_engine_membership(
            invoke_engine_membership(&self.transport, context, "terminate", json!([termination]))
                .await?,
        )
    }

    async fn list(
        &self,
        context: &NodeContext,
        query: EngineMembershipQuery,
    ) -> Result<Vec<EngineDescriptor>, EngineMembershipError> {
        decode_engine_membership(
            invoke_engine_membership(&self.transport, context, "list", json!([query])).await?,
        )
    }

    async fn recover_stale(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<ExpiredEngineLease>, EngineMembershipError> {
        decode_engine_membership(
            invoke_engine_membership(&self.transport, context, "recoverStale", json!([limit]))
                .await?,
        )
    }
}
