use crate::contracts::port_bridge::{PortBridgeRequest, PortBridgeTransport};
use crate::contracts::ports::{
    ActivationCompletion, ActivationIntent, ActivationReceipt, DURABLE_ACTIVATION_CAPABILITIES_V1,
    DURABLE_ACTIVATION_PORT_NAME, DurableActivationCancelRequest, DurableActivationClaimRequest,
    DurableActivationError, DurableActivationLease, DurableActivationPort,
    DurableActivationReconcileRequest, DurableActivationRecord, DurableActivationReleaseRequest,
    DurableActivationRenewal, SemanticCommitRequest,
};
use crate::domain::context::{ExecutionRef, NodeContext};
use async_trait::async_trait;
use chrono::Duration;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use std::sync::Arc;

/// A typed `DurableActivationPort` adapter over the versioned `durableActivation` bridge port.
///
/// Remote providers return a PortBridge success payload with one of these forms:
/// `{"status":"success","value":...}` or
/// `{"status":"error","error":{"kind":"stale_fence",...}}`. The outer PortBridge
/// envelope still represents transport failure; this inner envelope preserves durable activation
/// domain errors without flattening them to strings.
pub struct RemoteDurableActivationPort {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteDurableActivationPort {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }

    async fn invoke<A, T>(&self, operation: &str, args: A) -> Result<T, DurableActivationError>
    where
        A: Serialize,
        T: DeserializeOwned,
    {
        let args = serde_json::to_value(args).map_err(|_error| {
            DurableActivationError::Validation(format!(
                "could not encode durable activation request: {error}",
                error = "<redacted>"
            ))
        })?;
        let context = activation_request_context()?;
        let request =
            PortBridgeRequest::new(&context, DURABLE_ACTIVATION_PORT_NAME, operation, args);
        let response =
            self.transport.invoke(request).await.map_err(|_| {
                DurableActivationError::Unavailable("port bridge call failed".into())
            })?;
        match serde_json::from_value::<DurableActivationResponse<T>>(response).map_err(|_| {
            DurableActivationError::Unavailable(
                "port bridge returned an invalid durable activation response".into(),
            )
        })? {
            DurableActivationResponse::Success { value } => Ok(value),
            DurableActivationResponse::Error { error } => Err(error.into_domain()),
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum DurableActivationResponse<T> {
    Success { value: T },
    Error { error: DurableActivationErrorWire },
}

/// Stable JSON representation for the internally tagged Rust error enum.
/// Tuple variants cannot be serialized by Serde's internally tagged format, so the bridge uses
/// a named `message` field for those variants and preserves structured activation identifiers.
#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum DurableActivationErrorWire {
    Validation { message: String },
    DuplicateIntent { activation_id: String },
    StaleFence { activation_id: String },
    StaleSession { activation_id: String },
    TerminalConflict { activation_id: String },
    NotFound { activation_id: String },
    Unavailable { message: String },
}

impl DurableActivationErrorWire {
    pub(crate) fn into_domain(self) -> DurableActivationError {
        match self {
            Self::Validation { message } => DurableActivationError::Validation(message),
            Self::DuplicateIntent { activation_id } => {
                DurableActivationError::DuplicateIntent { activation_id }
            }
            Self::StaleFence { activation_id } => {
                DurableActivationError::StaleFence { activation_id }
            }
            Self::StaleSession { activation_id } => {
                DurableActivationError::StaleSession { activation_id }
            }
            Self::TerminalConflict { activation_id } => {
                DurableActivationError::TerminalConflict { activation_id }
            }
            Self::NotFound { activation_id } => DurableActivationError::NotFound { activation_id },
            Self::Unavailable { message } => DurableActivationError::Unavailable(message),
        }
    }
}

impl From<DurableActivationError> for DurableActivationErrorWire {
    fn from(error: DurableActivationError) -> Self {
        match error {
            DurableActivationError::Validation(message) => Self::Validation { message },
            DurableActivationError::DuplicateIntent { activation_id } => {
                Self::DuplicateIntent { activation_id }
            }
            DurableActivationError::StaleFence { activation_id } => {
                Self::StaleFence { activation_id }
            }
            DurableActivationError::StaleSession { activation_id } => {
                Self::StaleSession { activation_id }
            }
            DurableActivationError::TerminalConflict { activation_id } => {
                Self::TerminalConflict { activation_id }
            }
            DurableActivationError::NotFound { activation_id } => Self::NotFound { activation_id },
            DurableActivationError::Unavailable(message) => Self::Unavailable { message },
        }
    }
}

fn activation_request_context() -> Result<NodeContext, DurableActivationError> {
    let mut context = NodeContext::new();
    context.execution.execution = ExecutionRef::new("durableActivation", "v1").map_err(|_| {
        DurableActivationError::Validation("durable activation identity is invalid".into())
    })?;
    context.execution.invocation_id = uuid::Uuid::new_v4().to_string();
    Ok(context)
}

#[async_trait]
impl DurableActivationPort for RemoteDurableActivationPort {
    fn capabilities(&self) -> Vec<String> {
        DURABLE_ACTIVATION_CAPABILITIES_V1
            .iter()
            .map(|capability| (*capability).to_owned())
            .collect()
    }

    async fn enqueue(
        &self,
        intent: ActivationIntent,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.invoke("enqueue", intent).await
    }

    async fn claim_batch(
        &self,
        request: DurableActivationClaimRequest,
    ) -> Result<Vec<DurableActivationLease>, DurableActivationError> {
        self.invoke("claimBatch", request).await
    }

    async fn reconcile(
        &self,
        request: DurableActivationReconcileRequest,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        self.invoke("reconcile", request).await
    }

    async fn accept(
        &self,
        receipt: ActivationReceipt,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.invoke("accept", receipt).await
    }

    async fn renew(
        &self,
        renewal: DurableActivationRenewal,
    ) -> Result<DurableActivationLease, DurableActivationError> {
        self.invoke("renew", renewal).await
    }

    async fn complete(
        &self,
        completion: ActivationCompletion,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.invoke("complete", completion).await
    }

    async fn cancel(
        &self,
        request: DurableActivationCancelRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.invoke("cancel", request).await
    }

    async fn release(
        &self,
        request: DurableActivationReleaseRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.invoke("release", request).await
    }

    async fn recover_expired(
        &self,
        limit: usize,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        self.invoke("recoverExpired", json!({ "limit": limit }))
            .await
    }

    async fn mark_semantic_committed(
        &self,
        request: SemanticCommitRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.invoke("markSemanticCommitted", request).await
    }

    async fn purge_terminal(
        &self,
        retention: Duration,
        limit: usize,
    ) -> Result<u64, DurableActivationError> {
        let retention_ms = u64::try_from(retention.num_milliseconds()).map_err(|_| {
            DurableActivationError::Validation("activation retention is too large".into())
        })?;
        self.invoke(
            "purgeTerminal",
            json!({ "retentionMs": retention_ms, "limit": limit }),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::DurableActivationErrorWire;
    use crate::contracts::ports::DurableActivationError;

    #[test]
    fn error_wire_round_trips_every_variant() {
        let errors = [
            DurableActivationError::Validation("invalid intent".into()),
            DurableActivationError::DuplicateIntent {
                activation_id: "activation-1".into(),
            },
            DurableActivationError::StaleFence {
                activation_id: "activation-2".into(),
            },
            DurableActivationError::StaleSession {
                activation_id: "activation-3".into(),
            },
            DurableActivationError::TerminalConflict {
                activation_id: "activation-4".into(),
            },
            DurableActivationError::NotFound {
                activation_id: "activation-5".into(),
            },
            DurableActivationError::Unavailable("authority offline".into()),
        ];

        let round_tripped = errors
            .iter()
            .map(|error| {
                let wire = DurableActivationErrorWire::from(error.clone());
                let json = serde_json::to_value(wire).expect("serialize wire error");
                let wire: DurableActivationErrorWire =
                    serde_json::from_value(json).expect("deserialize wire error");
                wire.into_domain()
            })
            .collect::<Vec<_>>();

        assert_eq!(round_tripped, errors);
    }
}
