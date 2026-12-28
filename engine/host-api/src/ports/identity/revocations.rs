use std::collections::BTreeMap;
use std::sync::RwLock;

use chrono::{DateTime, Utc};
use thiserror::Error;

pub const MAX_REVOKED_SESSIONS: usize = 65_536;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RevokedSession {
    pub worker_id: String,
    pub session_id: String,
    pub expires_at: DateTime<Utc>,
}

impl RevokedSession {
    pub fn new(
        worker_id: impl Into<String>,
        session_id: impl Into<String>,
        expires_at: DateTime<Utc>,
    ) -> Result<Self, RevocationListError> {
        let entry = Self {
            worker_id: worker_id.into(),
            session_id: session_id.into(),
            expires_at,
        };
        if entry.worker_id.trim().is_empty()
            || entry.worker_id.len() > 256
            || entry.session_id.trim().is_empty()
            || entry.session_id.len() > 256
        {
            return Err(RevocationListError::InvalidSession);
        }
        Ok(entry)
    }
}

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum RevocationListError {
    #[error("revoked worker session is invalid")]
    InvalidSession,
    #[error("revoked session list is full")]
    CapacityExceeded,
    #[error("revoked session list lock is unavailable")]
    LockUnavailable,
    #[error("revoked session revision conflicts with the expected revision")]
    RevisionConflict { expected: u64, actual: u64 },
    #[error("revoked session revision cannot be incremented")]
    RevisionOverflow,
}

/// A bounded session-revocation set shared by the Host and worker broker.
pub struct RevocationList {
    state: RwLock<RevocationState>,
}

#[derive(Default)]
struct RevocationState {
    entries: BTreeMap<(String, String), DateTime<Utc>>,
    revision: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RevocationSnapshot {
    pub entries: Vec<RevokedSession>,
    pub revision: u64,
}

impl Default for RevocationList {
    fn default() -> Self {
        Self {
            state: RwLock::new(RevocationState::default()),
        }
    }
}

impl RevocationList {
    pub fn revision(&self) -> u64 {
        self.state
            .read()
            .map(|state| state.revision)
            .unwrap_or(u64::MAX)
    }

    pub fn revoke(
        &self,
        entry: RevokedSession,
        expected_revision: u64,
        now: DateTime<Utc>,
    ) -> Result<u64, RevocationListError> {
        if entry.expires_at <= now {
            return Err(RevocationListError::InvalidSession);
        }
        let mut state = self
            .state
            .write()
            .map_err(|_| RevocationListError::LockUnavailable)?;
        state.entries.retain(|_, expires_at| *expires_at > now);
        if expected_revision != state.revision {
            return Err(RevocationListError::RevisionConflict {
                expected: expected_revision,
                actual: state.revision,
            });
        }
        let key = (entry.worker_id, entry.session_id);
        if !state.entries.contains_key(&key) && state.entries.len() >= MAX_REVOKED_SESSIONS {
            return Err(RevocationListError::CapacityExceeded);
        }
        let revision = state
            .revision
            .checked_add(1)
            .ok_or(RevocationListError::RevisionOverflow)?;
        state.entries.insert(key, entry.expires_at);
        state.revision = revision;
        Ok(revision)
    }

    pub fn is_revoked(
        &self,
        worker_id: &str,
        session_id: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, RevocationListError> {
        let mut state = self
            .state
            .write()
            .map_err(|_| RevocationListError::LockUnavailable)?;
        state.entries.retain(|_, expires_at| *expires_at > now);
        Ok(state
            .entries
            .contains_key(&(worker_id.to_owned(), session_id.to_owned())))
    }

    pub fn active_entries(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<RevokedSession>, RevocationListError> {
        let mut state = self
            .state
            .write()
            .map_err(|_| RevocationListError::LockUnavailable)?;
        state.entries.retain(|_, expires_at| *expires_at > now);
        Ok(state
            .entries
            .iter()
            .map(|((worker_id, session_id), expires_at)| RevokedSession {
                worker_id: worker_id.clone(),
                session_id: session_id.clone(),
                expires_at: *expires_at,
            })
            .collect())
    }

    pub fn snapshot(&self, now: DateTime<Utc>) -> Result<RevocationSnapshot, RevocationListError> {
        let entries = self.active_entries(now)?;
        let revision = self
            .state
            .read()
            .map_err(|_| RevocationListError::LockUnavailable)?
            .revision;
        Ok(RevocationSnapshot { entries, revision })
    }

    pub fn restore(
        &self,
        snapshot: RevocationSnapshot,
        now: DateTime<Utc>,
    ) -> Result<(), RevocationListError> {
        if snapshot.entries.len() > MAX_REVOKED_SESSIONS {
            return Err(RevocationListError::CapacityExceeded);
        }
        let mut state = self
            .state
            .write()
            .map_err(|_| RevocationListError::LockUnavailable)?;
        state.entries.clear();
        for entry in snapshot.entries {
            if entry.expires_at > now {
                state
                    .entries
                    .insert((entry.worker_id, entry.session_id), entry.expires_at);
            }
        }
        state.revision = snapshot.revision;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone, Utc};

    use super::{RevocationList, RevocationListError, RevokedSession};

    #[test]
    fn revoked_session_is_rejected_until_expiry_and_then_removed() {
        // Arrange
        let now = Utc
            .with_ymd_and_hms(2026, 10, 18, 12, 0, 0)
            .single()
            .expect("test time");
        let revocations = RevocationList::default();
        let entry = RevokedSession::new("worker-1", "session-1", now + Duration::hours(1))
            .expect("revoked session");

        // Act
        revocations.revoke(entry, 0, now).expect("revoke session");
        let active = revocations
            .is_revoked("worker-1", "session-1", now + Duration::minutes(30))
            .expect("lookup active entry");
        let expired = revocations
            .is_revoked("worker-1", "session-1", now + Duration::hours(1))
            .expect("lookup expired entry");

        // Assert
        assert!(active);
        assert!(!expired);
    }

    #[test]
    fn revoked_session_ids_are_validated() {
        // Arrange
        let now = Utc
            .with_ymd_and_hms(2026, 10, 18, 12, 0, 0)
            .single()
            .expect("test time");

        // Act
        let result = RevokedSession::new(" ", "session-1", now);

        // Assert
        assert_eq!(result, Err(RevocationListError::InvalidSession));
    }
}
