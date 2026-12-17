use std::collections::BTreeMap;

pub const ASYNC_API_VERSION: &str = "flektor.async.v1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Payload {
    pub bytes: Vec<u8>,
    pub content_type: String,
}

impl Payload {
    pub fn new(bytes: impl Into<Vec<u8>>, content_type: impl Into<String>) -> Self {
        Self {
            bytes: bytes.into(),
            content_type: content_type.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AsyncError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub terminal: bool,
    pub correlation_id: Option<String>,
    pub envelope_json: Option<String>,
}

impl AsyncError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable: false,
            terminal: false,
            correlation_id: None,
            envelope_json: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallPoll {
    Pending,
    Ready(Payload),
    Cancelled,
    Error(AsyncError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CallState {
    Pending,
    Ready(Payload),
    Cancelled,
    Error(AsyncError),
}

#[derive(Clone, Debug, Default)]
pub struct CallSession {
    state: Option<CallState>,
}

impl CallSession {
    pub fn new() -> Self {
        Self {
            state: Some(CallState::Pending),
        }
    }

    pub fn poll(&self) -> CallPoll {
        match self.state.as_ref() {
            Some(CallState::Pending) => CallPoll::Pending,
            Some(CallState::Ready(payload)) => CallPoll::Ready(payload.clone()),
            Some(CallState::Cancelled) => CallPoll::Cancelled,
            Some(CallState::Error(error)) => CallPoll::Error(error.clone()),
            None => CallPoll::Error(AsyncError::new("HANDLE_CLOSED", "call handle is closed")),
        }
    }

    pub fn resolve(&mut self, payload: Payload) -> Result<(), AsyncError> {
        self.ensure_pending()?;
        self.state = Some(CallState::Ready(payload));
        Ok(())
    }

    pub fn fail(&mut self, error: AsyncError) -> Result<(), AsyncError> {
        self.ensure_pending()?;
        self.state = Some(CallState::Error(error));
        Ok(())
    }

    pub fn cancel(&mut self) {
        if matches!(self.state, Some(CallState::Pending)) {
            self.state = Some(CallState::Cancelled);
        }
    }

    pub fn close(&mut self) {
        self.state = None;
    }

    fn ensure_pending(&self) -> Result<(), AsyncError> {
        if matches!(self.state, Some(CallState::Pending)) {
            Ok(())
        } else {
            Err(AsyncError::new(
                "CALL_ALREADY_SETTLED",
                "call is already settled",
            ))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamItem {
    pub stream_id: String,
    pub sequence: u64,
    pub cursor: u64,
    pub payload: Payload,
    pub final_item: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamPoll {
    Pending,
    Item(StreamItem),
    Completed { cursor: u64 },
    Cancelled,
    Error(AsyncError),
}

#[derive(Clone, Debug)]
pub struct StreamSession {
    stream_id: String,
    durable: bool,
    next_sequence: u64,
    cursor: u64,
    acknowledged: u64,
    credit: u32,
    items: Vec<StreamItem>,
    inputs: Vec<Payload>,
    completed: bool,
    cancelled: bool,
    send_closed: bool,
    error: Option<AsyncError>,
}

impl StreamSession {
    pub fn new(stream_id: impl Into<String>, durable: bool, initial_credit: u32) -> Self {
        Self {
            stream_id: stream_id.into(),
            durable,
            next_sequence: 1,
            cursor: 0,
            acknowledged: 0,
            credit: initial_credit,
            items: Vec::new(),
            inputs: Vec::new(),
            completed: false,
            cancelled: false,
            send_closed: false,
            error: None,
        }
    }

    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }

    pub fn durable(&self) -> bool {
        self.durable
    }

    pub fn cursor(&self) -> u64 {
        self.cursor
    }

    pub fn acknowledged(&self) -> u64 {
        self.acknowledged
    }

    pub fn poll(&mut self) -> StreamPoll {
        if self.cancelled {
            return StreamPoll::Cancelled;
        }
        if let Some(error) = &self.error {
            return StreamPoll::Error(error.clone());
        }
        if let Some(item) = self.items.first().cloned() {
            self.items.remove(0);
            return StreamPoll::Item(item);
        }
        if self.completed {
            StreamPoll::Completed {
                cursor: self.cursor,
            }
        } else {
            StreamPoll::Pending
        }
    }

    pub fn grant_credit(&mut self, amount: u32) -> Result<(), AsyncError> {
        self.ensure_active()?;
        self.credit = self
            .credit
            .checked_add(amount)
            .ok_or_else(|| AsyncError::new("CREDIT_OVERFLOW", "stream credit overflow"))?;
        Ok(())
    }

    pub fn push(&mut self, payload: Payload, final_item: bool) -> Result<u64, AsyncError> {
        self.ensure_active()?;
        if self.credit == 0 {
            return Err(AsyncError::new(
                "BACKPRESSURE",
                "stream has no available credit",
            ));
        }
        if self.completed {
            return Err(AsyncError::new(
                "STREAM_COMPLETED",
                "stream is already completed",
            ));
        }
        self.credit -= 1;
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.cursor = sequence;
        self.items.push(StreamItem {
            stream_id: self.stream_id.clone(),
            sequence,
            cursor: sequence,
            payload,
            final_item,
        });
        if final_item {
            self.completed = true;
        }
        Ok(sequence)
    }

    pub fn complete(&mut self) -> Result<(), AsyncError> {
        self.ensure_active()?;
        self.completed = true;
        Ok(())
    }

    pub fn acknowledge(&mut self, sequence: u64) -> Result<(), AsyncError> {
        self.ensure_active()?;
        if sequence > self.cursor {
            return Err(AsyncError::new(
                "INVALID_CURSOR",
                "cannot acknowledge a sequence that was not produced",
            ));
        }
        if sequence > self.acknowledged {
            self.acknowledged = sequence;
        }
        Ok(())
    }

    pub fn close_send(&mut self) -> Result<(), AsyncError> {
        self.ensure_active()?;
        self.send_closed = true;
        Ok(())
    }

    pub fn send(&mut self, payload: Payload) -> Result<(), AsyncError> {
        self.ensure_active()?;
        if self.send_closed {
            return Err(AsyncError::new("SEND_CLOSED", "stream input is closed"));
        }
        self.inputs.push(payload);
        Ok(())
    }

    pub fn take_input(&mut self) -> Option<Payload> {
        if self.inputs.is_empty() {
            None
        } else {
            Some(self.inputs.remove(0))
        }
    }

    pub fn send_closed(&self) -> bool {
        self.send_closed
    }

    pub fn cancel(&mut self) {
        self.cancelled = true;
        self.items.clear();
        self.inputs.clear();
    }

    pub fn fail(&mut self, error: AsyncError) {
        self.error = Some(error);
        self.items.clear();
    }

    fn ensure_active(&self) -> Result<(), AsyncError> {
        if self.cancelled {
            Err(AsyncError::new("STREAM_CANCELLED", "stream is cancelled"))
        } else if self.error.is_some() {
            Err(AsyncError::new("STREAM_FAILED", "stream has failed"))
        } else {
            Ok(())
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct DurableStreamLog {
    streams: BTreeMap<String, Vec<StreamItem>>,
    compacted_before: BTreeMap<String, u64>,
}

impl DurableStreamLog {
    pub fn append(&mut self, item: StreamItem) -> Result<(), AsyncError> {
        let items = self.streams.entry(item.stream_id.clone()).or_default();
        if let Some(existing) = items.iter().find(|value| value.sequence == item.sequence) {
            if existing != &item {
                return Err(AsyncError::new(
                    "STREAM_SEQUENCE_CONFLICT",
                    "sequence was appended with a different payload",
                ));
            }
            return Ok(());
        }
        if items
            .last()
            .is_some_and(|existing| item.sequence <= existing.sequence)
        {
            return Err(AsyncError::new(
                "STREAM_SEQUENCE_OUT_OF_ORDER",
                "stream sequence must increase monotonically",
            ));
        }
        items.push(item);
        Ok(())
    }

    pub fn read_after(
        &self,
        stream_id: &str,
        after_cursor: u64,
        limit: usize,
    ) -> Result<Vec<StreamItem>, AsyncError> {
        let compacted = self.compacted_before.get(stream_id).copied().unwrap_or(0);
        if after_cursor < compacted {
            return Err(AsyncError::new(
                "CURSOR_EXPIRED",
                "requested stream cursor has been compacted",
            ));
        }
        Ok(self
            .streams
            .get(stream_id)
            .into_iter()
            .flat_map(|items| items.iter())
            .filter(|item| item.cursor > after_cursor)
            .take(limit)
            .cloned()
            .collect())
    }

    pub fn compact_before(&mut self, stream_id: impl Into<String>, cursor: u64) {
        let stream_id = stream_id.into();
        self.compacted_before.insert(stream_id.clone(), cursor);
        if let Some(items) = self.streams.get_mut(&stream_id) {
            items.retain(|item| item.cursor >= cursor);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::code::shared_core::async_api::{
        AsyncError, CallPoll, CallSession, DurableStreamLog, Payload, StreamItem, StreamPoll,
        StreamSession,
    };

    #[test]
    fn call_is_single_assignment_and_cancellation_is_idempotent() {
        // Arrange
        let mut call = CallSession::new();

        // Act
        call.cancel();
        call.cancel();
        let poll = call.poll();
        let resolve = call.resolve(Payload::new([], "application/octet-stream"));

        // Assert
        assert_eq!(poll, CallPoll::Cancelled);
        assert!(resolve.is_err());
    }

    #[test]
    fn stream_applies_credit_and_ack_is_monotonic() {
        // Arrange
        let mut stream = StreamSession::new("s", true, 1);

        // Act
        let first_push = stream.push(Payload::new(b"one", "text/plain"), false);
        let blocked_push = stream.push(Payload::new(b"two", "text/plain"), false);
        let first_poll = stream.poll();
        let first_ack = stream.acknowledge(1);
        let credit = stream.grant_credit(1);
        let second_push = stream.push(Payload::new(b"two", "text/plain"), true);
        let second_ack = stream.acknowledge(1);
        let acknowledged = stream.acknowledged();
        let invalid_ack = stream.acknowledge(3);

        // Assert
        assert_eq!(first_push, Ok(1));
        assert!(blocked_push.is_err());
        assert!(matches!(first_poll, StreamPoll::Item(_)));
        assert!(first_ack.is_ok());
        assert!(credit.is_ok());
        assert_eq!(second_push, Ok(2));
        assert!(second_ack.is_ok());
        assert_eq!(acknowledged, 1);
        assert!(invalid_ack.is_err());
    }

    #[test]
    fn durable_log_is_idempotent_and_rejects_expired_cursors() {
        // Arrange
        let mut log = DurableStreamLog::default();
        let item = StreamItem {
            stream_id: "s".into(),
            sequence: 1,
            cursor: 1,
            payload: Payload::new(b"one", "text/plain"),
            final_item: false,
        };

        // Act
        log.append(item.clone()).unwrap();
        log.append(item).unwrap();
        let item_count = log.read_after("s", 0, 10).unwrap().len();
        log.compact_before("s", 2);
        let expired_read = log.read_after("s", 0, 10);

        // Assert
        assert_eq!(item_count, 1);
        assert!(matches!(
            expired_read,
            Err(AsyncError { code, .. }) if code == "CURSOR_EXPIRED"
        ));
    }

    #[test]
    fn call_stream_and_log_cover_success_failure_close_and_limits() {
        // Arrange
        let payload = Payload::new(b"value".to_vec(), "text/plain");
        let mut call = CallSession::new();
        let mut stream = StreamSession::new("stream", true, 1);
        let item = StreamItem {
            stream_id: "stream".into(),
            sequence: 1,
            cursor: 1,
            payload: payload.clone(),
            final_item: true,
        };
        let mut log = DurableStreamLog::default();

        // Act
        call.resolve(payload.clone()).expect("resolve");
        let ready = call.poll();
        let call_error = call.fail(AsyncError::new("SETTLED", "settled"));
        let sequence = stream.push(payload.clone(), true).expect("push");
        let item_poll = stream.poll();
        let completed_poll = stream.poll();
        stream.grant_credit(1).expect("credit");
        let push_after_complete = stream.push(payload.clone(), false);
        stream.close_send().expect("close send");
        let send_closed = stream.send(payload.clone());
        stream.cancel();
        let cancelled = stream.complete();
        let append = log.append(item.clone());
        let duplicate = log.append(item.clone());
        let out_of_order = log.append(StreamItem {
            sequence: 1,
            payload: Payload::new(b"different", "text/plain"),
            ..item
        });

        // Assert
        assert!(matches!(ready, CallPoll::Ready(_)));
        assert!(call_error.is_err());
        assert_eq!(sequence, 1);
        assert!(matches!(item_poll, StreamPoll::Item(_)));
        assert!(matches!(
            completed_poll,
            StreamPoll::Completed { cursor: 1 }
        ));
        assert!(matches!(push_after_complete, Err(error) if error.code == "STREAM_COMPLETED"));
        assert!(matches!(send_closed, Err(error) if error.code == "SEND_CLOSED"));
        assert!(matches!(cancelled, Err(error) if error.code == "STREAM_CANCELLED"));
        assert!(append.is_ok());
        assert!(duplicate.is_ok());
        assert!(matches!(out_of_order, Err(error) if error.code == "STREAM_SEQUENCE_CONFLICT"));
        assert!(log.read_after("stream", 0, 1).is_ok());
    }
}
