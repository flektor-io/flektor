use async_trait::async_trait;
use thiserror::Error;

use crate::ports::{ConnectorKey, NodeContext};

pub const EXTERNAL_EXECUTION_RESERVATION_PORT_NAME: &str = "external_execution_reservation";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalExecutionReservationRequest {
    pub connector: String,
    pub invocation_id: String,
    pub resource_scope: String,
    pub max_concurrent: u32,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum ExternalExecutionReservationError {
    #[error("external execution capacity is exhausted")]
    LimitExceeded,
    #[error("external execution reservation is unavailable")]
    Unavailable,
    #[error("external execution reservation request is invalid")]
    PolicyDenied,
}

#[async_trait]
pub trait ExternalExecutionLease: Send {
    async fn release(self: Box<Self>) -> Result<(), ExternalExecutionReservationError>;

    async fn retain_on_uncertain(self: Box<Self>) -> Result<(), ExternalExecutionReservationError> {
        drop(self);
        Ok(())
    }
}

#[async_trait]
pub trait ExternalExecutionReservationPort: Send + Sync {
    async fn acquire(
        &self,
        context: &NodeContext,
        request: ExternalExecutionReservationRequest,
    ) -> Result<Box<dyn ExternalExecutionLease>, ExternalExecutionReservationError>;
}

pub struct ExternalExecutionReservationConnectorKey;

impl ConnectorKey for ExternalExecutionReservationConnectorKey {
    type Port = dyn ExternalExecutionReservationPort;

    const NAME: &'static str = EXTERNAL_EXECUTION_RESERVATION_PORT_NAME;
}
