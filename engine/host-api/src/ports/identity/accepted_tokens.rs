use std::sync::RwLock;

use chrono::{DateTime, Duration, Utc};
use subtle::ConstantTimeEq;
use thiserror::Error;
use tokio::sync::watch;
use zeroize::Zeroizing;

pub const MAX_ACCEPTED_TOKEN_OVERLAP: Duration = Duration::hours(24);

struct TokenWindow {
    current: Zeroizing<String>,
    next: Option<Zeroizing<String>>,
    next_not_after: Option<DateTime<Utc>>,
    revision: u64,
}

/// A bounded, in-memory bearer-token window shared by authenticators and host administration.
pub struct AcceptedTokens {
    window: RwLock<TokenWindow>,
    revisions: watch::Sender<u64>,
}

/// A redacted view of the accepted-token window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AcceptedTokensStatus {
    pub revision: u64,
    pub overlap_active: bool,
    pub next_not_after: Option<DateTime<Utc>>,
}

/// The token window cannot be applied because its values or deadline are invalid.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum AcceptedTokensError {
    #[error("current token must not be empty")]
    EmptyCurrent,
    #[error("next token must not be empty")]
    EmptyNext,
    #[error("overlapping tokens must be distinct")]
    DuplicateTokens,
    #[error("a next token requires an expiration time")]
    MissingDeadline,
    #[error("a deadline requires a next token")]
    UnexpectedDeadline,
    #[error("token overlap deadline must be in the future")]
    ExpiredDeadline,
    #[error("token overlap cannot exceed 24 hours")]
    WindowTooLong,
    #[error("token window lock is unavailable")]
    LockUnavailable,
    #[error("token window revision conflicts with the expected revision")]
    RevisionConflict { expected: u64, actual: u64 },
    #[error("token window revision cannot be incremented")]
    RevisionOverflow,
}

impl AcceptedTokens {
    pub fn new(current: impl Into<String>) -> Result<Self, AcceptedTokensError> {
        let current = Zeroizing::new(current.into());
        if current.trim().is_empty() {
            return Err(AcceptedTokensError::EmptyCurrent);
        }
        Ok(Self {
            revisions: watch::channel(0).0,
            window: RwLock::new(TokenWindow {
                current,
                next: None,
                next_not_after: None,
                revision: 0,
            }),
        })
    }

    /// Atomically replaces the window after validating its bounded deadline.
    pub fn replace(
        &self,
        current: impl Into<String>,
        next: Option<String>,
        next_not_after: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<u64, AcceptedTokensError> {
        self.replace_if_revision(current, next, next_not_after, None, now)
    }

    pub fn replace_if_revision(
        &self,
        current: impl Into<String>,
        next: Option<String>,
        next_not_after: Option<DateTime<Utc>>,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
    ) -> Result<u64, AcceptedTokensError> {
        let current = Zeroizing::new(current.into());
        if current.trim().is_empty() {
            return Err(AcceptedTokensError::EmptyCurrent);
        }
        let next = next.map(Zeroizing::new);
        match (&next, next_not_after) {
            (Some(next), Some(deadline)) => {
                if next.trim().is_empty() {
                    return Err(AcceptedTokensError::EmptyNext);
                }
                if tokens_match(&current, next) {
                    return Err(AcceptedTokensError::DuplicateTokens);
                }
                if deadline <= now {
                    return Err(AcceptedTokensError::ExpiredDeadline);
                }
                if deadline - now > MAX_ACCEPTED_TOKEN_OVERLAP {
                    return Err(AcceptedTokensError::WindowTooLong);
                }
            }
            (Some(_), None) => return Err(AcceptedTokensError::MissingDeadline),
            (None, Some(_)) => return Err(AcceptedTokensError::UnexpectedDeadline),
            (None, None) => {}
        }
        let mut guard = self
            .window
            .write()
            .map_err(|_| AcceptedTokensError::LockUnavailable)?;
        if let Some(expected) = expected_revision
            && expected != guard.revision
        {
            return Err(AcceptedTokensError::RevisionConflict {
                expected,
                actual: guard.revision,
            });
        }
        let revision = guard
            .revision
            .checked_add(1)
            .ok_or(AcceptedTokensError::RevisionOverflow)?;
        *guard = TokenWindow {
            current,
            next,
            next_not_after,
            revision,
        };
        self.revisions.send_replace(revision);
        Ok(revision)
    }

    /// Subscribes to committed revisions without polling or carrying credential values.
    /// The watch channel retains only the latest revision, bounding memory for slow streams.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.revisions.subscribe()
    }

    /// Returns the deadline only for the credential being retired. The replacement credential
    /// has no renewal deadline in this window. Both slots are compared without formatting secrets.
    pub fn retirement_deadline(
        &self,
        presented: &str,
    ) -> Result<Option<DateTime<Utc>>, AcceptedTokensError> {
        let window = self
            .window
            .read()
            .map_err(|_| AcceptedTokensError::LockUnavailable)?;
        let current_matches = tokens_match(&window.current, presented);
        let next_matches = window
            .next
            .as_ref()
            .is_some_and(|token| tokens_match(token, presented));
        Ok(if current_matches && !next_matches {
            window.next_not_after
        } else {
            None
        })
    }

    /// Checks both credential slots without returning or formatting either secret.
    #[must_use]
    pub fn accepts(&self, presented: &str, now: DateTime<Utc>) -> bool {
        let Ok(window) = self.window.read() else {
            return false;
        };
        let current_matches = tokens_match(&window.current, presented);
        let next_matches = window
            .next
            .as_ref()
            .is_some_and(|token| tokens_match(token, presented));
        let overlap_active = window
            .next_not_after
            .is_some_and(|deadline| now <= deadline);
        next_matches || (current_matches && (window.next.is_none() || overlap_active))
    }

    /// Returns overlap metadata without revealing either token.
    pub fn status(&self, now: DateTime<Utc>) -> Result<AcceptedTokensStatus, AcceptedTokensError> {
        let window = self
            .window
            .read()
            .map_err(|_| AcceptedTokensError::LockUnavailable)?;
        Ok(AcceptedTokensStatus {
            revision: window.revision,
            overlap_active: window
                .next_not_after
                .is_some_and(|deadline| now <= deadline),
            next_not_after: window.next_not_after,
        })
    }
}

fn tokens_match(expected: &str, presented: &str) -> bool {
    expected.len() == presented.len() && bool::from(expected.as_bytes().ct_eq(presented.as_bytes()))
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone, Utc};

    use super::{AcceptedTokens, AcceptedTokensError, MAX_ACCEPTED_TOKEN_OVERLAP};

    #[tokio::test]
    async fn retirement_subscription_observes_only_committed_revisions_and_latest_window() {
        // Arrange
        let now = Utc::now();
        let deadline = now + Duration::minutes(1);
        let tokens = AcceptedTokens::new("current-sentinel").expect("tokens");
        let mut revisions = tokens.subscribe();

        // Act
        let rejected = tokens.replace("current-sentinel", Some("next-sentinel".into()), None, now);
        let changed_after_rejection = revisions.has_changed().expect("subscription");
        tokens
            .replace(
                "current-sentinel",
                Some("next-sentinel".into()),
                Some(deadline),
                now,
            )
            .expect("rotation");
        revisions.changed().await.expect("committed change");
        let revision = *revisions.borrow_and_update();
        let current = tokens
            .retirement_deadline("current-sentinel")
            .expect("current");
        let next = tokens.retirement_deadline("next-sentinel").expect("next");
        let unknown = tokens
            .retirement_deadline("unknown-sentinel")
            .expect("unknown");

        // Assert
        assert_eq!(rejected, Err(AcceptedTokensError::MissingDeadline));
        assert!(!changed_after_rejection);
        assert_eq!(revision, 1);
        assert_eq!(current, Some(deadline));
        assert_eq!((next, unknown), (None, None));
    }

    #[test]
    fn accepted_tokens_switch_from_both_values_to_next_after_deadline() {
        // Arrange
        let now = Utc
            .with_ymd_and_hms(2026, 10, 18, 12, 0, 0)
            .single()
            .expect("test time");
        let deadline = now + Duration::minutes(15);
        let tokens = AcceptedTokens::new("old-token").expect("token window");
        tokens
            .replace("old-token", Some("new-token".into()), Some(deadline), now)
            .expect("valid overlap");

        // Act
        let before_deadline = (
            tokens.accepts("old-token", deadline - Duration::nanoseconds(1)),
            tokens.accepts("new-token", deadline - Duration::nanoseconds(1)),
        );
        let after_deadline = (
            tokens.accepts("old-token", deadline + Duration::nanoseconds(1)),
            tokens.accepts("new-token", deadline + Duration::nanoseconds(1)),
        );
        let status = tokens.status(deadline + Duration::nanoseconds(1));

        // Assert
        assert_eq!(before_deadline, (true, true));
        assert_eq!(after_deadline, (false, true));
        let status = status.expect("status");
        assert!(!status.overlap_active);
        assert_eq!(status.next_not_after, Some(deadline));
        assert_eq!(status.revision, 1);
    }

    #[test]
    fn accepted_tokens_reject_deadlines_over_the_maximum_without_changing_state() {
        // Arrange
        let now = Utc
            .with_ymd_and_hms(2026, 10, 18, 12, 0, 0)
            .single()
            .expect("test time");
        let tokens = AcceptedTokens::new("old-token").expect("token window");

        // Act
        let result = tokens.replace(
            "old-token",
            Some("new-token".into()),
            Some(now + MAX_ACCEPTED_TOKEN_OVERLAP + Duration::seconds(1)),
            now,
        );
        let old_token_is_still_accepted = tokens.accepts("old-token", now);
        let new_token_is_rejected = !tokens.accepts("new-token", now);

        // Assert
        assert_eq!(result, Err(AcceptedTokensError::WindowTooLong));
        assert!(old_token_is_still_accepted);
        assert!(new_token_is_rejected);
    }
}
