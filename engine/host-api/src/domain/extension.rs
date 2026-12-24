//! Transport-neutral workflow extension commands and their persisted journal.

use std::collections::BTreeSet;
use std::iter::Rev;
use std::slice::Iter as SliceIter;
use std::sync::Arc;
use std::vec::IntoIter as VecIntoIter;

use serde::de::DeserializeOwned;
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::domain::context::ExecutionRef;

const MAX_HISTORY_CHUNK_ENTRIES: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationTarget {
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    pub workflow: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_tag: Option<String>,
    pub key: String,
    #[serde(default = "default_run_handler")]
    pub handler: String,
}

fn default_run_handler() -> String {
    "run".into()
}

#[derive(Clone, Debug)]
struct HistoryChunk<T> {
    previous: Option<Arc<HistoryChunk<T>>>,
    entries: Arc<Vec<T>>,
    start: usize,
    end: usize,
}

/// Append-only history that shares prior chunks when a workflow execution advances.
#[derive(Clone, Debug)]
pub struct AppendOnlyHistory<T> {
    tail: Option<Arc<HistoryChunk<T>>>,
    len: usize,
}

impl<T> Default for AppendOnlyHistory<T> {
    fn default() -> Self {
        Self { tail: None, len: 0 }
    }
}

impl<T> AppendOnlyHistory<T> {
    pub fn from_vec(entries: Vec<T>) -> Self {
        if entries.is_empty() {
            return Self::default();
        }
        let len = entries.len();
        let mut entries = entries.into_iter();
        let mut tail = None;
        loop {
            let chunk = entries
                .by_ref()
                .take(MAX_HISTORY_CHUNK_ENTRIES)
                .collect::<Vec<_>>();
            if chunk.is_empty() {
                break;
            }
            let end = chunk.len();
            tail = Some(Arc::new(HistoryChunk {
                previous: tail,
                entries: Arc::new(chunk),
                start: 0,
                end,
            }));
        }
        Self { tail, len }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn iter(&self) -> AppendOnlyHistoryIter<'_, T> {
        let mut chunks = Vec::new();
        let mut current = self.tail.as_deref();
        while let Some(chunk) = current {
            chunks.push(&chunk.entries[chunk.start..chunk.end]);
            current = chunk.previous.as_deref();
        }
        AppendOnlyHistoryIter {
            chunks: chunks.into_iter().rev(),
            current: None,
            remaining: self.len,
        }
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn append_shared(&mut self, entries: Arc<Vec<T>>) {
        if entries.is_empty() {
            return;
        }
        self.len = self.len.saturating_add(entries.len());
        let mut start = 0;
        while start < entries.len() {
            let end = start
                .saturating_add(MAX_HISTORY_CHUNK_ENTRIES)
                .min(entries.len());
            self.tail = Some(Arc::new(HistoryChunk {
                previous: self.tail.clone(),
                entries: Arc::clone(&entries),
                start,
                end,
            }));
            start = end;
        }
    }

    pub fn append_owned(&mut self, entries: Vec<T>) {
        self.append_shared(Arc::new(entries));
    }
}

impl<T: Clone> AppendOnlyHistory<T> {
    pub fn map_entries(&self, mut replace: impl FnMut(&T) -> Option<T>) -> Self {
        let mut chunks = Vec::new();
        let mut current = self.tail.as_deref();
        while let Some(chunk) = current {
            chunks.push(chunk);
            current = chunk.previous.as_deref();
        }

        let mut mapped_entries = Vec::with_capacity(chunks.len());
        let mut oldest_changed_chunk = None;
        for (chunk_index, chunk) in chunks.iter().enumerate() {
            let mut changed_entries: Option<Vec<T>> = None;
            let entries = &chunk.entries[chunk.start..chunk.end];
            for (index, entry) in entries.iter().enumerate() {
                if let Some(replacement) = replace(entry) {
                    let changed = changed_entries.get_or_insert_with(|| entries[..index].to_vec());
                    changed.push(replacement);
                } else if let Some(changed) = changed_entries.as_mut() {
                    changed.push(entry.clone());
                }
            }
            if let Some(entries) = changed_entries {
                oldest_changed_chunk = Some(chunk_index);
                let end = entries.len();
                mapped_entries.push(Some((Arc::new(entries), end)));
            } else {
                mapped_entries.push(None);
            }
        }
        let Some(oldest_changed_chunk) = oldest_changed_chunk else {
            return self.clone();
        };
        let mut tail = chunks[oldest_changed_chunk].previous.clone();
        for chunk_index in (0..=oldest_changed_chunk).rev() {
            let (entries, start, end) = mapped_entries[chunk_index]
                .take()
                .map(|(entries, end)| (entries, 0, end))
                .unwrap_or_else(|| {
                    (
                        Arc::clone(&chunks[chunk_index].entries),
                        chunks[chunk_index].start,
                        chunks[chunk_index].end,
                    )
                });
            tail = Some(Arc::new(HistoryChunk {
                previous: tail,
                entries,
                start,
                end,
            }));
        }
        Self {
            tail,
            len: self.len,
        }
    }
}

pub struct AppendOnlyHistoryIter<'a, T> {
    chunks: Rev<VecIntoIter<&'a [T]>>,
    current: Option<SliceIter<'a, T>>,
    remaining: usize,
}

impl<'a, T> Iterator for AppendOnlyHistoryIter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(next) = self.current.as_mut().and_then(Iterator::next) {
                self.remaining = self.remaining.saturating_sub(1);
                return Some(next);
            }
            self.current = Some(self.chunks.next()?.iter());
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<T> ExactSizeIterator for AppendOnlyHistoryIter<'_, T> {}

impl<T: PartialEq> PartialEq for AppendOnlyHistory<T> {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter().eq(other.iter())
    }
}

impl<T: Eq> Eq for AppendOnlyHistory<T> {}

impl<T: Serialize> Serialize for AppendOnlyHistory<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut sequence = serializer.serialize_seq(Some(self.len))?;
        for entry in self.iter() {
            sequence.serialize_element(entry)?;
        }
        sequence.end()
    }
}

impl<'de, T: DeserializeOwned> Deserialize<'de> for AppendOnlyHistory<T> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Vec::<T>::deserialize(deserializer).map(Self::from_vec)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandMessage {
    pub index: u32,
    pub command: Command,
    pub fingerprint: CommandFingerprint,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum Command {
    Input {
        payload: Vec<u8>,
        content_type: String,
    },
    Run {
        name: String,
        completion_id: u32,
        effect_id: String,
    },
    Sleep {
        duration_ms: u64,
        completion_id: u32,
        name: Option<String>,
    },
    Call {
        target: InvocationTarget,
        payload: Vec<u8>,
        content_type: String,
        completion_id: u32,
    },
    Send {
        target: InvocationTarget,
        payload: Vec<u8>,
        content_type: String,
        idempotency_key: String,
    },
    GetState {
        key: Vec<u8>,
        completion_id: u32,
    },
    SetState {
        key: Vec<u8>,
        value: Vec<u8>,
        content_type: String,
    },
    ClearState {
        key: Vec<u8>,
    },
    GetPromise {
        name: String,
        completion_id: u32,
    },
    CreateAwakeable {
        name: String,
        ttl_ms: Option<u64>,
        completion_id: u32,
    },
    CompletePromise {
        name: String,
        value: ValueOrFailure,
    },
    Attach {
        execution: ExecutionRef,
        completion_id: u32,
    },
    GetOutput {
        execution: ExecutionRef,
        completion_id: u32,
    },
    Output {
        value: ValueOrFailure,
    },
    End,
    Cancel {
        reason: String,
    },
}

impl Command {
    pub const fn id(&self) -> u16 {
        match self {
            Self::Input { .. } => 1,
            Self::Run { .. } => 2,
            Self::Sleep { .. } => 3,
            Self::Call { .. } => 4,
            Self::Send { .. } => 5,
            Self::GetState { .. } => 6,
            Self::SetState { .. } => 7,
            Self::ClearState { .. } => 8,
            Self::GetPromise { .. } => 9,
            Self::CompletePromise { .. } => 10,
            Self::Attach { .. } => 11,
            Self::GetOutput { .. } => 12,
            Self::Output { .. } => 13,
            Self::End => 14,
            Self::Cancel { .. } => 15,
            Self::CreateAwakeable { .. } => 16,
        }
    }

    pub const fn name(&self) -> &'static str {
        match self {
            Self::Input { .. } => "Input",
            Self::Run { .. } => "Run",
            Self::Sleep { .. } => "Sleep",
            Self::Call { .. } => "Call",
            Self::Send { .. } => "Send",
            Self::GetState { .. } => "GetState",
            Self::SetState { .. } => "SetState",
            Self::ClearState { .. } => "ClearState",
            Self::GetPromise { .. } => "GetPromise",
            Self::CompletePromise { .. } => "CompletePromise",
            Self::Attach { .. } => "Attach",
            Self::GetOutput { .. } => "GetOutput",
            Self::Output { .. } => "Output",
            Self::End => "End",
            Self::Cancel { .. } => "Cancel",
            Self::CreateAwakeable { .. } => "CreateAwakeable",
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: service command is serializable."
    )]
    pub fn fingerprint(&self) -> CommandFingerprint {
        let semantic = serde_json::to_vec(self).expect("service command is serializable");
        CommandFingerprint {
            command_id: self.id(),
            name: self.name().into(),
            semantic_payload_sha256: Sha256::digest(semantic).into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandFingerprint {
    pub command_id: u16,
    pub name: String,
    pub semantic_payload_sha256: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationMessage {
    pub completion_id: u32,
    pub result: ValueOrFailure,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
/// Value carried by a workflow extension notification.
pub enum ValueOrFailure {
    /// Carries a successful extension result.
    Value {
        /// Encoded result bytes.
        bytes: Vec<u8>,
        /// Media type describing the encoded bytes.
        content_type: String,
    },
    /// Completion without a value payload.
    Void,
    /// Failure returned by the extension.
    Failure(Failure),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Failure {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub retryable: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowExtensionJournal {
    #[serde(default, skip_serializing_if = "AppendOnlyHistory::is_empty")]
    pub commands: AppendOnlyHistory<CommandMessage>,
    #[serde(default, skip_serializing_if = "AppendOnlyHistory::is_empty")]
    pub notifications: AppendOnlyHistory<NotificationMessage>,
    #[serde(default, with = "base64_arc_bytes")]
    pub opaque_state: Arc<Vec<u8>>,
    #[serde(default)]
    pub observed_cursor: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowExtensionJournalPatch {
    #[serde(default, skip_serializing_if = "arc_vec_is_empty")]
    pub commands_append: Arc<Vec<CommandMessage>>,
    #[serde(default, skip_serializing_if = "arc_vec_is_empty")]
    pub notifications_append: Arc<Vec<NotificationMessage>>,
    #[serde(default, with = "base64_arc_bytes")]
    pub opaque_state: Arc<Vec<u8>>,
    #[serde(default)]
    pub observed_cursor: u32,
}

impl WorkflowExtensionJournal {
    pub fn validate_patch(
        &self,
        patch: &WorkflowExtensionJournalPatch,
    ) -> Result<(), &'static str> {
        let mut expected_notifications = BTreeSet::new();
        for notification in self.notifications.iter() {
            if notification.completion_id == 0
                || !expected_notifications.insert(notification.completion_id)
            {
                return Err("workflow journal contains invalid notification identifiers");
            }
        }
        for (offset, command) in patch.commands_append.iter().enumerate() {
            let expected = self.commands.len().saturating_add(offset);
            let expected =
                u32::try_from(expected).map_err(|_| "workflow journal index overflow")?;
            if command.index != expected || command.fingerprint != command.command.fingerprint() {
                return Err("workflow journal append does not continue the committed command list");
            }
        }
        for notification in patch.notifications_append.iter() {
            if notification.completion_id == 0
                || !expected_notifications.insert(notification.completion_id)
            {
                return Err(
                    "workflow journal notifications require unique positive completion ids",
                );
            }
        }
        let command_count = self
            .commands
            .len()
            .saturating_add(patch.commands_append.len());
        if self.observed_cursor as usize > self.commands.len()
            || patch.observed_cursor < self.observed_cursor
            || patch.observed_cursor as usize > command_count
        {
            return Err("workflow journal cursor cannot move backwards");
        }
        Ok(())
    }

    pub fn apply_patch(&mut self, patch: &WorkflowExtensionJournalPatch) {
        self.commands
            .append_shared(Arc::clone(&patch.commands_append));
        self.notifications
            .append_shared(Arc::clone(&patch.notifications_append));
        self.opaque_state = Arc::clone(&patch.opaque_state);
        self.observed_cursor = patch.observed_cursor;
    }
}

impl WorkflowExtensionJournalPatch {
    pub fn merge(&mut self, patch: &Self) {
        if self.commands_append.is_empty() {
            self.commands_append = Arc::clone(&patch.commands_append);
        } else if !patch.commands_append.is_empty() {
            Arc::make_mut(&mut self.commands_append).extend(patch.commands_append.iter().cloned());
        }
        if self.notifications_append.is_empty() {
            self.notifications_append = Arc::clone(&patch.notifications_append);
        } else if !patch.notifications_append.is_empty() {
            Arc::make_mut(&mut self.notifications_append)
                .extend(patch.notifications_append.iter().cloned());
        }
        self.opaque_state = Arc::clone(&patch.opaque_state);
        self.observed_cursor = self.observed_cursor.max(patch.observed_cursor);
    }
}

fn arc_vec_is_empty<T>(values: &Arc<Vec<T>>) -> bool {
    values.is_empty()
}

mod base64_arc_bytes {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use serde::de::Error as DeError;
    use serde::{Deserialize, Deserializer, Serializer};
    use std::sync::Arc;

    pub(super) fn serialize<S>(bytes: &Arc<Vec<u8>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&STANDARD.encode(bytes.as_slice()))
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<Arc<Vec<u8>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = String::deserialize(deserializer)?;
        STANDARD
            .decode(encoded)
            .map(Arc::new)
            .map_err(DeError::custom)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::{Value, from_value, json, to_value, to_vec};

    use super::MAX_HISTORY_CHUNK_ENTRIES;
    use crate::domain::extension::{
        AppendOnlyHistory, Command, CommandMessage, Failure, NotificationMessage, ValueOrFailure,
        WorkflowExtensionJournal,
    };

    #[test]
    fn command_fingerprint_is_stable_for_the_wire_command() {
        let command = Command::End;
        let fingerprint = command.fingerprint();

        assert_eq!(fingerprint.command_id, 14);
        assert_eq!(fingerprint.name, "End");
        assert_eq!(fingerprint.semantic_payload_sha256.len(), 32);
    }

    #[test]
    fn workflow_extension_journal_uses_base64_for_opaque_bytes_and_roundtrips() {
        let command = Command::End;
        let journal = WorkflowExtensionJournal {
            commands: AppendOnlyHistory::from_vec(vec![CommandMessage {
                index: 0,
                fingerprint: command.fingerprint(),
                command,
            }]),
            notifications: AppendOnlyHistory::from_vec(vec![NotificationMessage {
                completion_id: 1,
                result: ValueOrFailure::Failure(Failure {
                    code: "example".into(),
                    message: "redacted".into(),
                    retryable: false,
                }),
            }]),
            opaque_state: Arc::new(b"state".to_vec()),
            observed_cursor: 1,
        };

        let encoded = to_value(&journal).expect("journal serializes");
        assert_eq!(encoded["opaqueState"], Value::String("c3RhdGU=".into()));
        assert_eq!(
            from_value::<WorkflowExtensionJournal>(encoded).expect("encoded fixture deserializes"),
            journal
        );
    }

    #[test]
    fn workflow_extension_journal_clones_share_immutable_history() {
        let command = Command::End;
        let journal = WorkflowExtensionJournal {
            commands: AppendOnlyHistory::from_vec(vec![CommandMessage {
                index: 0,
                fingerprint: command.fingerprint(),
                command,
            }]),
            notifications: AppendOnlyHistory::from_vec(vec![NotificationMessage {
                completion_id: 1,
                result: ValueOrFailure::Value {
                    bytes: to_vec(&json!("ok")).expect("fixture JSON serializes"),
                    content_type: "application/json".into(),
                },
            }]),
            opaque_state: Arc::new(Vec::new()),
            observed_cursor: 1,
        };
        let cloned = journal.clone();

        assert!(Arc::ptr_eq(
            journal.commands.tail.as_ref().expect("command tail"),
            cloned.commands.tail.as_ref().expect("cloned command tail")
        ));
        assert!(Arc::ptr_eq(
            journal
                .notifications
                .tail
                .as_ref()
                .expect("notification tail"),
            cloned
                .notifications
                .tail
                .as_ref()
                .expect("cloned notification tail")
        ));
    }

    #[test]
    fn append_only_history_appends_by_sharing_its_committed_prefix() {
        let command = Command::End;
        let original = AppendOnlyHistory::from_vec(vec![CommandMessage {
            index: 0,
            fingerprint: command.fingerprint(),
            command,
        }]);
        let original_tail = Arc::clone(original.tail.as_ref().expect("original tail"));
        let mut appended = original.clone();
        appended.append_owned(vec![CommandMessage {
            index: 1,
            fingerprint: Command::End.fingerprint(),
            command: Command::End,
        }]);

        assert_eq!(original.len(), 1);
        assert_eq!(appended.len(), 2);
        assert!(Arc::ptr_eq(
            appended
                .tail
                .as_ref()
                .and_then(|tail| tail.previous.as_ref())
                .expect("shared prefix"),
            &original_tail
        ));
        assert_eq!(
            appended.iter().map(|entry| entry.index).collect::<Vec<_>>(),
            [0, 1]
        );
        assert_eq!(
            to_value(&appended).expect("history serializes"),
            json!([
                {
                    "index": 0,
                    "command": {"command": "end"},
                    "fingerprint": serde_json::to_value(Command::End.fingerprint())
                        .expect("fingerprint serializes")
                },
                {
                    "index": 1,
                    "command": {"command": "end"},
                    "fingerprint": serde_json::to_value(Command::End.fingerprint())
                        .expect("fingerprint serializes")
                }
            ])
        );
    }

    #[test]
    fn large_appends_use_bounded_chunks_over_the_shared_batch() {
        let entries = Arc::new((0_u32..130).collect::<Vec<_>>());
        let mut history = AppendOnlyHistory::default();
        history.append_shared(Arc::clone(&entries));

        let chunks = [
            history.tail.as_deref().expect("tail chunk"),
            history
                .tail
                .as_deref()
                .and_then(|chunk| chunk.previous.as_deref())
                .expect("middle chunk"),
            history
                .tail
                .as_deref()
                .and_then(|chunk| chunk.previous.as_deref())
                .and_then(|chunk| chunk.previous.as_deref())
                .expect("first chunk"),
        ];

        assert!(chunks.iter().all(|chunk| {
            chunk.end - chunk.start <= MAX_HISTORY_CHUNK_ENTRIES
                && Arc::ptr_eq(&chunk.entries, &entries)
        }));
        assert_eq!(history.iter().copied().collect::<Vec<_>>(), *entries);
    }

    #[test]
    fn mapping_a_tail_entry_shares_the_unchanged_prefix() {
        let mut history = AppendOnlyHistory::default();
        history.append_owned(vec![0_u32, 1]);
        history.append_owned(vec![2_u32, 3]);
        let prefix = Arc::clone(
            history
                .tail
                .as_ref()
                .and_then(|tail| tail.previous.as_ref())
                .expect("prefix chunk"),
        );

        let mapped = history.map_entries(|entry| (*entry == 3).then_some(30));

        assert_eq!(mapped.iter().copied().collect::<Vec<_>>(), [0, 1, 2, 30]);
        assert!(Arc::ptr_eq(
            mapped
                .tail
                .as_ref()
                .and_then(|tail| tail.previous.as_ref())
                .expect("mapped prefix"),
            &prefix
        ));
    }
}
