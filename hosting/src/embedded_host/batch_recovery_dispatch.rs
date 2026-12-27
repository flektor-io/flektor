use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::runtime::Handle as RuntimeHandle;
use tokio::time::interval as TimeInterval;

use chrono::Utc;
use flektor_contracts::ports::{BatchCursor, BatchLedgerPort};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use super::EmbeddedControlHost;
use crate::protocol_impl::control::ControlErrorCode;

const RECOVERY_DISPATCH_PAGE_SIZE: usize = 16;
const RECOVERY_DISPATCH_POLL_INTERVAL: Duration = Duration::from_secs(5);

pub(super) struct BatchDispatcher {
    ledger: Arc<dyn BatchLedgerPort>,
}

impl BatchDispatcher {
    pub(super) fn spawn(
        ledger: Arc<dyn BatchLedgerPort>,
        host: Weak<EmbeddedControlHost>,
        cancellation: CancellationToken,
    ) -> Result<JoinHandle<()>, String> {
        let dispatcher = Self { ledger };
        let runtime = RuntimeHandle::try_current()
            .map_err(|_| "batch recovery dispatcher requires a Tokio runtime".to_owned())?;
        Ok(runtime.spawn(async move {
            dispatcher.run(host, cancellation).await;
        }))
    }

    async fn run(self, host: Weak<EmbeddedControlHost>, cancellation: CancellationToken) {
        let mut interval = TimeInterval(RECOVERY_DISPATCH_POLL_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut cursor: Option<BatchCursor> = None;
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = interval.tick() => {}
            }
            let candidates = tokio::select! {
                _ = cancellation.cancelled() => return,
                candidates = self.ledger.list_recoverable_batches(
                    Utc::now(),
                    cursor.clone(),
                    RECOVERY_DISPATCH_PAGE_SIZE,
                ) => match candidates {
                    Ok(candidates) => candidates,
                    Err(_) => {
                        tracing::warn!("batch recovery dispatcher could not list candidates");
                        continue;
                    }
                }
            };
            cursor = candidates.last().map(|candidate| BatchCursor {
                updated_at: candidate.updated_at,
                batch_id: candidate.batch_id.clone(),
            });
            if candidates.is_empty() {
                cursor = None;
            }
            for candidate in candidates {
                if cancellation.is_cancelled() {
                    return;
                }
                let Some(host) = host.upgrade() else {
                    return;
                };
                let authority = match host
                    .authorize_batch_recovery_principal(
                        &candidate.principal,
                        &candidate.scope,
                        "resume",
                    )
                    .await
                {
                    Ok(authority) => authority,
                    Err(error) if error.code == ControlErrorCode::PermissionDenied => {
                        continue;
                    }
                    Err(_) => {
                        tracing::warn!(
                            "batch recovery dispatcher could not reauthorize a candidate"
                        );
                        continue;
                    }
                };
                // Shutdown can start while authority is slow; admit nothing after it.
                if cancellation.is_cancelled() {
                    return;
                }
                let config = match host.runtime_config.try_config() {
                    Ok(config) => config,
                    Err(_) => {
                        tracing::warn!(
                            "batch recovery dispatcher could not read runtime configuration"
                        );
                        continue;
                    }
                };
                if host
                    .run_batch(
                        authority,
                        &candidate.scope,
                        &candidate.batch_id,
                        config.recovery.max_in_flight,
                        config.recovery.rate_per_second,
                        config.recovery.consecutive_failure_threshold,
                        cancellation.child_token(),
                    )
                    .await
                    .is_err()
                {
                    tracing::warn!("batch recovery dispatcher could not finish a recovery attempt");
                }
            }
        }
    }
}
