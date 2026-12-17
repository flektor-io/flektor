use std::sync::{Arc, Mutex};

use crate::host_support::data_plane::ChangePosition;
use flektor_contracts::domain::error::CoreError;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CdcJournalAction {
    Suspend,
    Wake,
    Reconnect,
    Cancel,
    Checkpoint,
    BatchPublished,
    LoadCommitted,
    Crash,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CdcJournalEntry {
    pub event_id: String,
    pub sequence: u64,
    pub subscription_id: String,
    pub pipeline_id: String,
    pub shard: String,
    pub epoch: i64,
    pub action: CdcJournalAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<ChangePosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_key: Option<String>,
}

impl CdcJournalEntry {
    fn validate(&self) -> Result<(), CoreError> {
        if self.event_id.trim().is_empty()
            || self.sequence == 0
            || self.subscription_id.trim().is_empty()
            || self.pipeline_id.trim().is_empty()
            || self.shard.trim().is_empty()
            || self.epoch <= 0
        {
            return Err(CoreError::Message {
                message: "CDC journal entry has invalid identity".into(),
            });
        }
        if let Some(checkpoint) = &self.checkpoint {
            checkpoint.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct CdcJournal {
    entries: Arc<Mutex<Vec<CdcJournalEntry>>>,
}

impl CdcJournal {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn append(&self, mut entry: CdcJournalEntry) -> Result<CdcJournalEntry, CoreError> {
        let mut entries = self.entries.lock().map_err(|_| CoreError::Store {
            reason: "CDC journal lock poisoned".into(),
        })?;
        if let Some(existing) = entries.iter().find(|item| item.event_id == entry.event_id) {
            return Ok(existing.clone());
        }
        entry.sequence = entries
            .last()
            .map_or(1, |item| item.sequence.saturating_add(1));
        entry.validate()?;
        entries.push(entry.clone());
        Ok(entry)
    }

    pub fn entries(&self) -> Result<Vec<CdcJournalEntry>, CoreError> {
        self.entries
            .lock()
            .map(|entries| entries.clone())
            .map_err(|_| CoreError::Store {
                reason: "CDC journal lock poisoned".into(),
            })
    }

    pub fn restore(entries: Vec<CdcJournalEntry>) -> Result<Self, CoreError> {
        let journal = Self::new();
        let mut previous = 0_u64;
        for entry in &entries {
            entry.validate()?;
            if entry.sequence != previous.saturating_add(1) {
                return Err(CoreError::Message {
                    message: "CDC journal sequence is not contiguous".into(),
                });
            }
            previous = entry.sequence;
        }
        *journal.entries.lock().map_err(|_| CoreError::Store {
            reason: "CDC journal lock poisoned".into(),
        })? = entries;
        Ok(journal)
    }
}

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::cdc::journal::{
        CdcJournal, CdcJournalAction, CdcJournalEntry,
    };

    fn entry(event_id: &str) -> CdcJournalEntry {
        CdcJournalEntry {
            event_id: event_id.into(),
            sequence: 99,
            subscription_id: "subscription".into(),
            pipeline_id: "orders".into(),
            shard: "0".into(),
            epoch: 1,
            action: CdcJournalAction::BatchPublished,
            checkpoint: None,
            batch_key: Some("batch".into()),
        }
    }

    #[test]
    fn journal_assigns_sequences_deduplicates_and_restores_contiguous_entries() {
        // Arrange
        let journal = CdcJournal::new();

        // Act
        let first = journal.append(entry("one")).expect("first");
        let duplicate = journal.append(entry("one")).expect("duplicate");
        let second = journal.append(entry("two")).expect("second");
        let restored = CdcJournal::restore(journal.entries().expect("entries"));
        let gap = CdcJournal::restore(vec![entry("one"), {
            let mut item = entry("two");
            item.sequence = 3;
            item
        }]);

        // Assert
        assert_eq!(first.sequence, 1);
        assert_eq!(duplicate.sequence, 1);
        assert_eq!(second.sequence, 2);
        assert!(restored.is_ok());
        assert!(gap.is_err());
    }

    #[test]
    fn journal_rejects_invalid_identity() {
        // Arrange
        let journal = CdcJournal::new();
        let mut invalid = entry("one");
        invalid.pipeline_id.clear();

        // Act
        let result = journal.append(invalid);

        // Assert
        assert!(result.is_err());
        assert!(journal.entries().expect("entries").is_empty());
    }
}
