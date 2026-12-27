use flektor_contracts::ports::{
    ARCHIVE_PAYLOAD_REDACTION_VERSION, ArchiveEventRedactionError, ArchiveEventRedactor,
    ExecutionEvent,
};
use serde_json::Value;

use crate::policy::redaction::{definition_map, redact_for_persistence};

/// Applies the runtime's workflow-aware redaction policy to archived journal events.
pub struct RuntimeArchiveEventRedactor;

impl ArchiveEventRedactor for RuntimeArchiveEventRedactor {
    fn version(&self) -> u16 {
        ARCHIVE_PAYLOAD_REDACTION_VERSION
    }

    fn redact(&self, event: &ExecutionEvent) -> Result<Value, ArchiveEventRedactionError> {
        let value =
            serde_json::to_value(event).map_err(|_| ArchiveEventRedactionError::InvalidEvent)?;
        let definition = definition_map(&event.after.definition);
        Ok(redact_for_persistence(&value, &definition))
    }
}
