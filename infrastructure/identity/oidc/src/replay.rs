use std::collections::HashMap;
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};

pub(crate) enum ReplayError {
    Repeated,
    Full,
}

pub(crate) struct ReplayWindow {
    capacity: usize,
    entries: Mutex<HashMap<[u8; 32], DateTime<Utc>>>,
}

impl ReplayWindow {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Mutex::new(HashMap::with_capacity(capacity.min(4_096))),
        }
    }

    pub(crate) fn record(
        &self,
        token_id: &str,
        valid_until: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<(), ReplayError> {
        let token_id: [u8; 32] = Sha256::digest(token_id.as_bytes()).into();
        let Ok(mut entries) = self.entries.lock() else {
            return Err(ReplayError::Full);
        };
        entries.retain(|_, expires_at| *expires_at >= now);
        if entries.contains_key(&token_id) {
            return Err(ReplayError::Repeated);
        }
        if entries.len() >= self.capacity {
            return Err(ReplayError::Full);
        }
        entries.insert(token_id, valid_until);
        Ok(())
    }
}
