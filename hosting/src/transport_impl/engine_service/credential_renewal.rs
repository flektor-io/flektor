//! Host-authoritative renewal notices for an opted-in worker's presented credential.
//!
//! A stream owns one credential copy to compare subsequent window revisions. The shared watch
//! channel retains only a revision; it never queues secrets or spawns a task per revision.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio::sync::watch;
use tonic::Status;

use crate::contracts::ports::AcceptedTokens;

use super::flektor_engine_v1::worker_activation_frame::Payload;
use super::flektor_engine_v1::{WorkerActivationFrame, WorkerCredentialRenewal};

pub(super) const CREDENTIAL_RENEWAL_CAPABILITY: &str = "flektor.worker.credential-renewal.v1";

pub(super) struct CredentialRenewalNotices {
    tokens: Arc<AcceptedTokens>,
    presented: String,
    revisions: watch::Receiver<u64>,
    initial: bool,
}

impl CredentialRenewalNotices {
    pub(super) fn new(tokens: Arc<AcceptedTokens>, presented: String) -> Self {
        let revisions = tokens.subscribe();
        Self {
            tokens,
            presented,
            revisions,
            initial: true,
        }
    }

    pub(super) async fn next(&mut self) -> Result<WorkerActivationFrame, Status> {
        if !self.initial {
            self.revisions
                .changed()
                .await
                .map_err(|_| Status::unavailable("credential authority is unavailable"))?;
        }
        self.initial = false;
        self.revisions.borrow_and_update();
        let deadline = self
            .tokens
            .retirement_deadline(&self.presented)
            .map_err(|_| Status::unavailable("credential authority is unavailable"))?;
        Ok(Self::frame(deadline, Utc::now()))
    }

    fn frame(deadline: Option<DateTime<Utc>>, now: DateTime<Utc>) -> WorkerActivationFrame {
        let renew_after_ms = deadline.map_or(0, |deadline| {
            u64::try_from((deadline - now).num_milliseconds())
                .unwrap_or(0)
                .saturating_div(2)
                .min(30_000)
        });
        WorkerActivationFrame {
            payload: Some(Payload::CredentialRenewal(WorkerCredentialRenewal {
                next_not_after_unix_ms: deadline.map(|deadline| deadline.timestamp_millis()),
                renew_after_ms,
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Duration;

    use super::*;

    #[tokio::test]
    async fn already_open_stream_observes_rotation_and_cancellation_without_secrets() {
        // Arrange
        let tokens = Arc::new(AcceptedTokens::new("old-token-sentinel").expect("tokens"));
        let mut old = CredentialRenewalNotices::new(tokens.clone(), "old-token-sentinel".into());
        let mut next = CredentialRenewalNotices::new(tokens.clone(), "new-token-sentinel".into());
        let initial = old.next().await.expect("initial state");
        let now = Utc::now();
        let deadline = now + Duration::minutes(10);

        // Act
        tokens
            .replace(
                "old-token-sentinel",
                Some("new-token-sentinel".into()),
                Some(deadline),
                now,
            )
            .expect("rotation");
        let announced = old.next().await.expect("notice");
        let replacement = next.next().await.expect("replacement state");
        tokens
            .replace("new-token-sentinel", None, None, now)
            .expect("promotion");
        let cancelled = old.next().await.expect("cancelled deadline");

        // Assert
        for frame in [&initial, &replacement, &cancelled] {
            assert!(
                matches!(&frame.payload, Some(Payload::CredentialRenewal(value)) if value.next_not_after_unix_ms.is_none() && value.renew_after_ms == 0)
            );
        }
        assert!(
            matches!(&announced.payload, Some(Payload::CredentialRenewal(value)) if value.next_not_after_unix_ms == Some(deadline.timestamp_millis()) && value.renew_after_ms == 30_000)
        );
        let diagnostic = format!("{initial:?} {announced:?} {replacement:?} {cancelled:?}");
        assert!(!diagnostic.contains("token-sentinel"));
    }

    #[test]
    fn renewal_delay_stays_inside_short_windows_and_uses_the_host_clock() {
        // Arrange
        let now = Utc::now();
        let deadline = now + Duration::milliseconds(100);

        // Act
        let frame = CredentialRenewalNotices::frame(Some(deadline), now);
        let elapsed = CredentialRenewalNotices::frame(Some(now), deadline);

        // Assert
        assert!(
            matches!(frame.payload, Some(Payload::CredentialRenewal(value)) if value.renew_after_ms == 50)
        );
        assert!(
            matches!(elapsed.payload, Some(Payload::CredentialRenewal(value)) if value.renew_after_ms == 0)
        );
    }
}
