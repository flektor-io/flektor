//! Remote worker activation streams over the engine's versioned gRPC contract.
//!
//! `ActivationWorker` sends the canonical hello, including deployment, build, capabilities and
//! supported workflow manifests. The consumer handles activations and owns heartbeat cadence,
//! reconnect manifests for a static connection. Provider connections renew their credentials on
//! Host notices while retaining active leases. Dropping the client cancels its stream.

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use crate::client::{FlektorConnection, FlektorConnectionTokenProvider};
use flektor_host::protocol_impl::engine_service::WorkerActivationClient;

pub use flektor_contracts::ports::{
    Activation, ActivationCompletion, ActivationOutcome, ActivationReceipt, FlowControl,
    WorkerActivationReference, WorkerHello,
};
pub use flektor_host::protocol_impl::CONTRACT_DIGEST;
pub use flektor_host::protocol_impl::engine_service::{
    WorkerActivationCommand, WorkerClientError as ActivationWorkerError,
    WorkerClientEvent as ActivationWorkerEvent, WorkerNegotiationReason,
    WorkerNegotiationRejection,
};

/// Consumer-owned, authenticated worker connection with bounded outbound backpressure.
#[non_exhaustive]
pub struct ActivationWorker {
    inner: WorkerActivationClient,
    renewal: Option<WorkerRenewal>,
}

/// The provider and connection are retained for subsequent handshakes. A short synchronous lock
/// lets `send(&self)` maintain the lease manifest without holding a guard across network I/O.
struct WorkerRenewal {
    connection: FlektorConnection,
    provider: FlektorConnectionTokenProvider,
    hello: WorkerHello,
    handshake_timeout: Duration,
    renew_at: Option<Instant>,
    progress: Mutex<WorkerProgress>,
}

struct WorkerProgress {
    leases: Vec<WorkerActivationReference>,
    available_slots: u32,
    draining: bool,
}

impl ActivationWorker {
    /// Opens one worker stream within the supplied startup deadline. A configured connection
    /// timeout can shorten that deadline; neither timeout limits an established stream's lifetime.
    pub async fn connect(
        connection: FlektorConnection,
        hello: WorkerHello,
        handshake_timeout: Duration,
    ) -> Result<Self, ActivationWorkerError> {
        connection
            .validate()
            .map_err(|_| ActivationWorkerError::InvalidConnection)?;
        let handshake_timeout = connection
            .timeout
            .map_or(handshake_timeout, |timeout| timeout.min(handshake_timeout));
        let inner = WorkerActivationClient::connect(
            connection.endpoint,
            connection.token,
            hello,
            handshake_timeout,
        )
        .await?;
        Ok(Self {
            inner,
            renewal: None,
        })
    }

    /// Opens a provider-backed worker and renews its stream on Host-announced deadlines.
    /// The provider is consulted for every negotiation and stream admission. Renewal preserves
    /// active lease identities and fences, creates a fresh session, and binds outbound commands
    /// to that session. Activation handling and heartbeat cadence remain consumer-owned.
    pub async fn connect_with_token_provider(
        connection: FlektorConnection,
        token_provider: FlektorConnectionTokenProvider,
        mut hello: WorkerHello,
        handshake_timeout: Duration,
    ) -> Result<Self, ActivationWorkerError> {
        connection
            .validate()
            .map_err(|_| ActivationWorkerError::InvalidConnection)?;
        let handshake_timeout = connection
            .timeout
            .map_or(handshake_timeout, |timeout| timeout.min(handshake_timeout));
        hello
            .capabilities
            .insert("flektor.worker.credential-renewal.v1".into());
        let inner = WorkerActivationClient::connect_with_token_provider(
            connection.endpoint.clone(),
            || Some(token_provider()),
            hello.clone(),
            handshake_timeout,
        )
        .await?;
        let progress = Mutex::new(WorkerProgress {
            leases: hello.reconnect_manifest.clone(),
            available_slots: hello.available_slots.saturating_sub(
                u32::try_from(hello.reconnect_manifest.len())
                    .map_err(|_| ActivationWorkerError::Protocol)?,
            ),
            draining: hello.draining,
        });
        Ok(Self {
            inner,
            renewal: Some(WorkerRenewal {
                connection,
                provider: token_provider,
                hello,
                handshake_timeout,
                renew_at: None,
                progress,
            }),
        })
    }

    /// Receives an activation or control frame while preserving its lease identity and fence.
    pub async fn receive(
        &mut self,
    ) -> Result<Option<ActivationWorkerEvent>, ActivationWorkerError> {
        loop {
            let event = if let Some(deadline) =
                self.renewal.as_ref().and_then(|renewal| renewal.renew_at)
            {
                match timeout_at(deadline, self.inner.receive()).await {
                    Ok(event) => event?,
                    Err(_) => {
                        self.renew_stream().await?;
                        continue;
                    }
                }
            } else {
                self.inner.receive().await?
            };
            if let Some(renewal) = &mut self.renewal {
                match &event {
                    Some(ActivationWorkerEvent::CredentialRenewal {
                        next_not_after,
                        renew_after,
                    }) => {
                        renewal.renew_at = next_not_after.map(|_| Instant::now() + *renew_after);
                        continue;
                    }
                    Some(ActivationWorkerEvent::Activation(activation)) => {
                        let mut progress = renewal
                            .progress
                            .lock()
                            .map_err(|_| ActivationWorkerError::Protocol)?;
                        let already_present = progress
                            .leases
                            .iter()
                            .any(|lease| lease.activation_id == activation.activation_id);
                        progress
                            .leases
                            .retain(|lease| lease.activation_id != activation.activation_id);
                        if !already_present {
                            progress.available_slots = progress.available_slots.saturating_sub(1);
                        }
                        progress.leases.push(WorkerActivationReference {
                            activation_id: activation.activation_id.clone(),
                            lease_token: activation.lease_token.clone(),
                            fence: activation.fence,
                        });
                    }
                    _ => {}
                }
            }
            return Ok(event);
        }
    }

    async fn renew_stream(&mut self) -> Result<(), ActivationWorkerError> {
        let renewal = self
            .renewal
            .as_mut()
            .ok_or(ActivationWorkerError::Protocol)?;
        let mut hello = renewal.hello.clone();
        hello.session_id = Uuid::new_v4().to_string();
        let available_slots = {
            let progress = renewal
                .progress
                .lock()
                .map_err(|_| ActivationWorkerError::Protocol)?;
            hello.reconnect_manifest = progress.leases.clone();
            hello.draining = progress.draining;
            progress.available_slots
        };
        let inner = WorkerActivationClient::connect_with_token_provider(
            renewal.connection.endpoint.clone(),
            || Some((renewal.provider)()),
            hello.clone(),
            renewal.handshake_timeout,
        )
        .await?;
        inner
            .send(WorkerActivationCommand::FlowControl(FlowControl {
                available_slots,
            }))
            .await?;
        self.inner = inner;
        renewal.hello = hello;
        renewal.renew_at = None;
        Ok(())
    }

    /// Sends a receipt, completion, heartbeat, flow-control update, cancellation, or goodbye.
    pub async fn send(
        &self,
        mut command: WorkerActivationCommand,
    ) -> Result<(), ActivationWorkerError> {
        if let Some(renewal) = &self.renewal {
            let session_id = &renewal.hello.session_id;
            match &mut command {
                WorkerActivationCommand::Receipt(value) => value.session_id.clone_from(session_id),
                WorkerActivationCommand::Completion(value) => {
                    value.session_id.clone_from(session_id)
                }
                WorkerActivationCommand::Heartbeat {
                    session_id: value, ..
                }
                | WorkerActivationCommand::Goodbye {
                    session_id: value, ..
                } => value.clone_from(session_id),
                _ => {}
            }
            let retired = match &command {
                WorkerActivationCommand::Completion(value) => Some(WorkerActivationReference {
                    activation_id: value.activation_id.clone(),
                    lease_token: value.lease_token.clone(),
                    fence: value.fence,
                }),
                WorkerActivationCommand::Receipt(value) if !value.accepted => {
                    Some(WorkerActivationReference {
                        activation_id: value.activation_id.clone(),
                        lease_token: value.lease_token.clone(),
                        fence: value.fence,
                    })
                }
                _ => None,
            };
            let capacity = match &command {
                WorkerActivationCommand::Heartbeat {
                    available_slots,
                    draining,
                    ..
                } => Some((*available_slots, Some(*draining))),
                WorkerActivationCommand::FlowControl(value) => Some((value.available_slots, None)),
                _ => None,
            };
            self.inner.send(command).await?;
            let mut progress = renewal
                .progress
                .lock()
                .map_err(|_| ActivationWorkerError::Protocol)?;
            if let Some(retired) = retired {
                let previous_count = progress.leases.len();
                progress.leases.retain(|lease| lease != &retired);
                if progress.leases.len() < previous_count {
                    progress.available_slots = progress
                        .available_slots
                        .saturating_add(1)
                        .min(renewal.hello.available_slots);
                }
            }
            if let Some((available_slots, draining)) = capacity {
                progress.available_slots = available_slots;
                if let Some(draining) = draining {
                    progress.draining = draining;
                }
            }
            Ok(())
        } else {
            self.inner.send(command).await
        }
    }

    /// Cancels both stream directions and releases this client connection.
    pub fn close(self) {
        self.inner.close();
    }
}

#[cfg(test)]
mod tests;
