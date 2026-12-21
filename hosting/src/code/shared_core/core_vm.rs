use flektor_contracts::domain::context::ExecutionRef;
use flektor_core::engine_api::service::{
    Command, CommandFingerprint, CommandMessage, DurableFuture, EndMessage, Failure, FrameCodec,
    FrameDecoder, InvocationTarget as ServiceInvocationTarget, NotificationMessage, ServiceFrame,
    ServiceLimits, StartMessage, ValueOrFailure,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::error::Error;
use std::fmt::Display as FmtDisplay;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;

pub const SHARED_CORE_ABI_VERSION: &str = "flektor-sdk-shared-core-v1";
pub const MAX_AWAKEABLE_TTL_MS: u64 = 86_400_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InvocationPhase {
    #[default]
    WaitingStart,
    Replaying,
    Processing,
    Suspended,
    Closed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VmOptions {
    pub limits: ServiceLimits,

    pub strict_fingerprints: bool,
}

impl Default for VmOptions {
    fn default() -> Self {
        Self {
            limits: ServiceLimits::default(),
            strict_fingerprints: true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NotificationHandle(pub u32);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectContext {
    pub handle: NotificationHandle,
    pub effect_id: String,
    pub command_index: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Progress {
    ReadInput,
    AnyCompleted,
    ExecuteRun {
        handle: NotificationHandle,
        effect: EffectContext,
    },
    Cancelled,
    Suspended,
    Idle,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TakeOutput {
    Buffer(Vec<u8>),
    Empty,
    Closed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VmError {
    ProtocolViolation(String),
    JournalMismatch {
        index: u32,
        expected_name: String,
        received_name: String,
        expected_fingerprint: String,
        received_fingerprint: String,
    },
    InvalidPhase(InvocationPhase),
    NotificationUnknown(NotificationHandle),
    PayloadTooLarge {
        max: usize,
    },
    InputClosed,
    UnsupportedCapability(String),
    Decoder(String),
    HandleExhausted,
}

impl FmtDisplay for VmError {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        match self {
            Self::ProtocolViolation(_message) => {
                formatter.write_str("service protocol violation: <redacted>")
            }
            Self::JournalMismatch {
                index,
                received_name,
                ..
            } => write!(
                formatter,
                "journal mismatch at command {index} ({received_name})"
            ),
            Self::InvalidPhase(phase) => write!(formatter, "invalid VM phase {phase:?}"),
            Self::NotificationUnknown(_handle) => {
                formatter.write_str("unknown notification handle <redacted>")
            }
            Self::PayloadTooLarge { max } => write!(formatter, "payload exceeds {max} bytes"),
            Self::InputClosed => formatter.write_str("input is closed"),
            Self::UnsupportedCapability(capability) => {
                write!(formatter, "unsupported capability {capability}")
            }
            Self::Decoder(_message) => formatter.write_str("frame decoder error: <redacted>"),
            Self::HandleExhausted => formatter.write_str("notification handle space exhausted"),
        }
    }
}

impl Error for VmError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunExit {
    Success(Vec<u8>),
    TerminalFailure(Failure),
    RetryableFailure {
        failure: Failure,
        attempt_duration_ms: u64,
    },
}

#[derive(Clone, Debug)]
pub struct CoreVm {
    options: VmOptions,
    codec: FrameCodec,
    decoder: FrameDecoder,
    phase: InvocationPhase,
    start: Option<StartMessage>,
    journal: Vec<CommandMessage>,
    notifications: BTreeMap<NotificationHandle, ValueOrFailure>,
    pending_runs: BTreeMap<NotificationHandle, EffectContext>,
    output: VecDeque<Vec<u8>>,
    next_command_index: usize,
    next_handle: u32,
    input_closed: bool,
    relaxed_fingerprints: bool,
}

impl CoreVm {
    pub fn new(
        start: StartMessage,
        journal: Vec<CommandMessage>,
        notifications: Vec<NotificationMessage>,
        options: VmOptions,
    ) -> Self {
        let phase = if journal.is_empty() {
            InvocationPhase::Processing
        } else {
            InvocationPhase::Replaying
        };
        // A replay rebuilds handles from the first journal entry. Notifications carry the
        // results for those handles; advancing past them here would change command fingerprints.
        let next_handle = 1;
        let notification_map = notifications
            .into_iter()
            .map(|notification| {
                (
                    NotificationHandle(notification.completion_id),
                    notification.result,
                )
            })
            .collect();
        let codec = FrameCodec::new(options.limits.clone());
        let decoder = FrameDecoder::new(codec.clone());
        Self {
            relaxed_fingerprints: !options.strict_fingerprints,
            options,
            codec,
            decoder,
            phase,
            start: Some(start),
            journal,
            notifications: notification_map,
            pending_runs: BTreeMap::new(),
            output: VecDeque::new(),
            next_command_index: 0,
            next_handle,
            input_closed: false,
        }
    }

    pub fn phase(&self) -> InvocationPhase {
        self.phase
    }
    pub fn start(&self) -> Option<&StartMessage> {
        self.start.as_ref()
    }
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: VM start message is required."
    )]
    pub fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.start
            .as_ref()
            .map(|start| start.now)
            .expect("VM start message is required")
    }
    pub fn command_index(&self) -> u32 {
        self.next_command_index as u32
    }
    pub fn journal_len(&self) -> usize {
        self.journal.len()
    }
    pub fn relaxed_fingerprints(&self) -> bool {
        self.relaxed_fingerprints
    }
    pub fn journal_snapshot(&self) -> Vec<CommandMessage> {
        self.journal.clone()
    }
    pub fn is_ready_to_execute(&self) -> Result<bool, VmError> {
        Ok(matches!(
            self.phase,
            InvocationPhase::Processing | InvocationPhase::Replaying
        ))
    }

    pub fn notify_input(&mut self, bytes: &[u8]) -> Result<(), VmError> {
        if self.input_closed {
            return Err(VmError::InputClosed);
        }
        let frames = self
            .decoder
            .push(bytes)
            .map_err(|error| VmError::Decoder(error.to_string()))?;
        for frame in frames {
            self.consume_frame(frame)?;
        }
        Ok(())
    }

    pub fn notify_input_closed(&mut self) -> Result<(), VmError> {
        self.input_closed = true;
        if self.phase != InvocationPhase::Closed {
            self.phase = InvocationPhase::Suspended;
        }
        Ok(())
    }

    pub fn notify_transport_error(&mut self, error: impl Into<String>) {
        self.phase = InvocationPhase::Failed;
        self.output.clear();
        self.output.push_back(error_frame(error.into()));
    }

    fn consume_frame(&mut self, frame: ServiceFrame) -> Result<(), VmError> {
        match frame {
            ServiceFrame::Start(start) => {
                if self
                    .start
                    .as_ref()
                    .is_some_and(|existing| existing.invocation_id != start.invocation_id)
                {
                    return Err(VmError::ProtocolViolation(
                        "multiple invocation identities".into(),
                    ));
                }
                self.start = Some(start);
            }
            ServiceFrame::Notification(notification) => {
                self.notifications.insert(
                    NotificationHandle(notification.completion_id),
                    notification.result,
                );
                if self.phase == InvocationPhase::Suspended {
                    self.phase = InvocationPhase::Processing;
                }
            }
            ServiceFrame::Ack(ack) => {
                if let Some(completion) = ack.completion {
                    self.notifications.insert(
                        NotificationHandle(completion.completion_id),
                        completion.result,
                    );
                }
                if !ack.committed {
                    return Err(VmError::ProtocolViolation("uncommitted service ack".into()));
                }
                if self.phase == InvocationPhase::Suspended {
                    self.phase = InvocationPhase::Processing;
                }
            }
            ServiceFrame::End(_) => self.phase = InvocationPhase::Closed,
            ServiceFrame::Command(_) | ServiceFrame::Suspend(_) | ServiceFrame::Negotiate(_) => {
                return Err(VmError::ProtocolViolation(
                    "SDK VM received an engine-owned frame".into(),
                ));
            }
        }
        Ok(())
    }

    fn new_handle(&mut self) -> Result<NotificationHandle, VmError> {
        let handle = NotificationHandle(self.next_handle);
        self.next_handle = self
            .next_handle
            .checked_add(1)
            .ok_or(VmError::HandleExhausted)?;
        Ok(handle)
    }

    fn replay_or_append(&mut self, command: Command) -> Result<CommandMessage, VmError> {
        if matches!(
            self.phase,
            InvocationPhase::Closed | InvocationPhase::Failed
        ) {
            return Err(VmError::InvalidPhase(self.phase));
        }
        let index = self.next_command_index as u32;
        let fingerprint = command.fingerprint();
        if let Some(expected) = self.journal.get(self.next_command_index) {
            if self.options.strict_fingerprints && expected.fingerprint != fingerprint {
                self.phase = InvocationPhase::Failed;
                return Err(VmError::JournalMismatch {
                    index,
                    expected_name: expected.fingerprint.name.clone(),
                    received_name: fingerprint.name.clone(),
                    expected_fingerprint: fingerprint_hex(&expected.fingerprint),
                    received_fingerprint: fingerprint_hex(&fingerprint),
                });
            }
        } else {
            if self.journal.len() >= self.options.limits.max_journal_entries {
                return Err(VmError::PayloadTooLarge {
                    max: self.options.limits.max_journal_entries,
                });
            }
            self.journal.push(CommandMessage {
                index,
                command: command.clone(),
                fingerprint: fingerprint.clone(),
            });
            self.emit(&ServiceFrame::Command(CommandMessage {
                index,
                command: command.clone(),
                fingerprint: fingerprint.clone(),
            }))?;
        }
        self.next_command_index += 1;
        if self.next_command_index >= self.journal.len() {
            self.phase = InvocationPhase::Processing;
        }
        Ok(CommandMessage {
            index,
            command,
            fingerprint,
        })
    }

    fn emit(&mut self, frame: &ServiceFrame) -> Result<(), VmError> {
        let encoded = self
            .codec
            .encode(frame)
            .map_err(|error| VmError::Decoder(error.to_string()))?;
        if encoded.len() > self.options.limits.max_frame_bytes {
            return Err(VmError::PayloadTooLarge {
                max: self.options.limits.max_frame_bytes,
            });
        }
        self.output.push_back(encoded);
        Ok(())
    }

    pub fn take_output(&mut self) -> TakeOutput {
        self.output.pop_front().map_or_else(
            || {
                if self.phase == InvocationPhase::Closed {
                    TakeOutput::Closed
                } else {
                    TakeOutput::Empty
                }
            },
            TakeOutput::Buffer,
        )
    }

    pub fn input(&self) -> Result<&[u8], VmError> {
        self.start
            .as_ref()
            .map(|start| {
                start
                    .state
                    .first()
                    .map_or(&[][..], |entry| entry.value.as_slice())
            })
            .ok_or(VmError::InvalidPhase(self.phase))
    }

    pub fn state_get(&mut self, key: Vec<u8>) -> Result<NotificationHandle, VmError> {
        let handle = self.new_handle()?;
        self.replay_or_append(Command::GetState {
            key,
            completion_id: handle.0,
        })?;
        Ok(handle)
    }

    pub fn state_set(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        content_type: String,
    ) -> Result<(), VmError> {
        self.check_payload(&value)?;
        self.replay_or_append(Command::SetState {
            key,
            value,
            content_type,
        })?;
        Ok(())
    }

    pub fn state_clear(&mut self, key: Vec<u8>) -> Result<(), VmError> {
        self.replay_or_append(Command::ClearState { key })?;
        Ok(())
    }

    pub fn sleep(
        &mut self,
        duration_ms: u64,
        name: Option<String>,
    ) -> Result<NotificationHandle, VmError> {
        let handle = self.new_handle()?;
        self.replay_or_append(Command::Sleep {
            duration_ms,
            completion_id: handle.0,
            name,
        })?;
        Ok(handle)
    }

    pub fn call(
        &mut self,
        target: ServiceInvocationTarget,
        payload: Vec<u8>,
        content_type: String,
    ) -> Result<NotificationHandle, VmError> {
        self.check_payload(&payload)?;
        let handle = self.new_handle()?;
        self.replay_or_append(Command::Call {
            target,
            payload,
            content_type,
            completion_id: handle.0,
        })?;
        Ok(handle)
    }

    pub fn send(
        &mut self,
        target: ServiceInvocationTarget,
        payload: Vec<u8>,
        content_type: String,
        idempotency_key: String,
    ) -> Result<(), VmError> {
        self.check_payload(&payload)?;
        self.replay_or_append(Command::Send {
            target,
            payload,
            content_type,
            idempotency_key,
        })?;
        Ok(())
    }

    pub fn run(&mut self, name: String) -> Result<NotificationHandle, VmError> {
        let handle = self.new_handle()?;
        let index = self.next_command_index as u32;
        let effect_id = effect_id(
            self.start
                .as_ref()
                .map_or("", |start| start.invocation_id.as_str()),
            index,
        );
        self.replay_or_append(Command::Run {
            name,
            completion_id: handle.0,
            effect_id: effect_id.clone(),
        })?;
        if self.notifications.contains_key(&handle) {
            return Ok(handle);
        }
        self.pending_runs.insert(
            handle,
            EffectContext {
                handle,
                effect_id,
                command_index: index,
            },
        );
        Ok(handle)
    }

    pub fn get_promise(&mut self, name: String) -> Result<NotificationHandle, VmError> {
        let handle = self.new_handle()?;
        self.replay_or_append(Command::GetPromise {
            name,
            completion_id: handle.0,
        })?;
        Ok(handle)
    }

    pub fn create_awakeable(
        &mut self,
        name: String,
        ttl_ms: Option<u64>,
    ) -> Result<NotificationHandle, VmError> {
        if name.trim().is_empty() {
            return Err(VmError::ProtocolViolation(
                "awakeable name is required".into(),
            ));
        }
        if ttl_ms.is_some_and(|ttl| ttl == 0 || ttl > MAX_AWAKEABLE_TTL_MS) {
            return Err(VmError::ProtocolViolation(
                "awakeable ttl is outside the supported range".into(),
            ));
        }
        let handle = self.new_handle()?;
        self.replay_or_append(Command::CreateAwakeable {
            name,
            ttl_ms,
            completion_id: handle.0,
        })?;
        Ok(handle)
    }

    pub fn complete_promise(&mut self, name: String, value: ValueOrFailure) -> Result<(), VmError> {
        self.replay_or_append(Command::CompletePromise { name, value })?;
        Ok(())
    }

    pub fn cancel(&mut self, reason: String) -> Result<(), VmError> {
        self.replay_or_append(Command::Cancel { reason })?;
        Ok(())
    }

    pub fn attach(&mut self, execution: ExecutionRef) -> Result<NotificationHandle, VmError> {
        let handle = self.new_handle()?;
        self.replay_or_append(Command::Attach {
            execution,
            completion_id: handle.0,
        })?;
        Ok(handle)
    }

    pub fn get_output(&mut self, execution: ExecutionRef) -> Result<NotificationHandle, VmError> {
        let handle = self.new_handle()?;
        self.replay_or_append(Command::GetOutput {
            execution,
            completion_id: handle.0,
        })?;
        Ok(handle)
    }

    pub fn output(&mut self, value: ValueOrFailure) -> Result<(), VmError> {
        self.replay_or_append(Command::Output { value })?;
        Ok(())
    }

    pub fn end(&mut self) -> Result<(), VmError> {
        self.replay_or_append(Command::End)?;
        self.emit(&ServiceFrame::End(EndMessage {
            output: ValueOrFailure::Void,
        }))?;
        self.phase = InvocationPhase::Closed;
        Ok(())
    }

    pub fn propose_run_completion(
        &mut self,
        handle: NotificationHandle,
        exit: RunExit,
    ) -> Result<(), VmError> {
        let effect = self
            .pending_runs
            .get(&handle)
            .ok_or(VmError::NotificationUnknown(handle))?;
        let result = match exit {
            RunExit::Success(bytes) => ValueOrFailure::Value {
                bytes,
                content_type: "application/octet-stream".into(),
            },
            RunExit::TerminalFailure(failure) | RunExit::RetryableFailure { failure, .. } => {
                ValueOrFailure::Failure(failure)
            }
        };
        self.emit(&ServiceFrame::Notification(NotificationMessage {
            completion_id: effect.handle.0,
            result,
        }))?;
        Ok(())
    }

    pub fn completion(
        &self,
        handle: NotificationHandle,
    ) -> Result<Option<&ValueOrFailure>, VmError> {
        if handle.0 == 0
            || (handle.0 >= self.next_handle
                && !self.notifications.contains_key(&handle)
                && !self.pending_runs.contains_key(&handle))
        {
            return Err(VmError::NotificationUnknown(handle));
        }
        Ok(self.notifications.get(&handle))
    }

    pub fn is_pending_run(&self, handle: NotificationHandle) -> bool {
        self.pending_runs.contains_key(&handle)
    }

    pub fn deliver_completion(
        &mut self,
        handle: NotificationHandle,
        result: ValueOrFailure,
    ) -> Result<(), VmError> {
        if self.pending_runs.contains_key(&handle) {
            let exit = match result {
                ValueOrFailure::Value { bytes, .. } => RunExit::Success(bytes),
                ValueOrFailure::Void => RunExit::Success(Vec::new()),
                ValueOrFailure::Failure(failure) => RunExit::TerminalFailure(failure),
            };
            return self.propose_run_completion(handle, exit);
        }
        self.notifications.insert(handle, result);
        if self.phase == InvocationPhase::Suspended {
            self.phase = InvocationPhase::Processing;
        }
        Ok(())
    }

    pub fn progress(&mut self, awaiting: Option<&DurableFuture>) -> Result<Progress, VmError> {
        if let Some((handle, effect)) = self.pending_runs.iter().next()
            && !self.notifications.contains_key(handle)
        {
            return Ok(Progress::ExecuteRun {
                handle: *handle,
                effect: effect.clone(),
            });
        }
        if self.notifications.values().next().is_some() {
            return Ok(Progress::AnyCompleted);
        }
        if awaiting.is_some() && self.input_closed {
            self.phase = InvocationPhase::Suspended;
            return Ok(Progress::Suspended);
        }
        Ok(Progress::Idle)
    }

    fn check_payload(&self, payload: &[u8]) -> Result<(), VmError> {
        if payload.len() > self.options.limits.max_payload_bytes {
            Err(VmError::PayloadTooLarge {
                max: self.options.limits.max_payload_bytes,
            })
        } else {
            Ok(())
        }
    }
}

fn error_frame(message: String) -> Vec<u8> {
    let codec = FrameCodec::default();
    codec
        .encode(&ServiceFrame::End(EndMessage {
            output: ValueOrFailure::Failure(Failure {
                code: "TRANSPORT".into(),
                message,
                retryable: true,
            }),
        }))
        .unwrap_or_default()
}

fn effect_id(invocation_id: &str, command_index: u32) -> String {
    let mut digest = Sha256::new();
    digest.update(invocation_id.as_bytes());
    digest.update([0]);
    digest.update(command_index.to_be_bytes());
    format!(
        "effect:{}",
        digest
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    )
}

fn fingerprint_hex(fingerprint: &CommandFingerprint) -> String {
    fingerprint
        .semantic_payload_sha256
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::code::shared_core::core_vm::{
        CoreVm, NotificationHandle, RunExit, TakeOutput, VmError, VmOptions,
    };
    use flektor_contracts::domain::runtime::{PinnedProtocol, ProtocolVersion};
    use flektor_core::engine_api::service::{
        AckMessage, Command, CommandMessage, FrameCodec,
        InvocationTarget as ServiceInvocationTarget, NotificationMessage, ServiceFrame,
        StartMessage, StateEntry, ValueOrFailure,
    };

    fn start() -> StartMessage {
        StartMessage {
            invocation_id: "inv".into(),
            debug_id: "debug".into(),
            target: ServiceInvocationTarget {
                namespace: "default".into(),
                environment: None,
                workflow: "demo".into(),
                version: "1.0.0".into(),
                version_tag: None,
                key: "key".into(),
                handler: "run".into(),
            },
            key: "key".into(),
            known_entries: 0,
            state: vec![StateEntry {
                key: b"input".to_vec(),
                value: b"value".to_vec(),
                content_type: "text/plain".into(),
            }],
            partial_state: false,
            random_seed: 7,
            idempotency_key: "id".into(),
            protocol: PinnedProtocol::new(ProtocolVersion::V1, Default::default()),
            code_revision: "rev".into(),
            deployment_id: None,
            now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
        }
    }

    #[test]
    fn vm_owns_indexes_and_emits_commands() {
        let mut vm = CoreVm::new(start(), vec![], vec![], VmOptions::default());

        let handle = vm.sleep(10, Some("pause".into())).unwrap();

        let command_index = vm.command_index();
        let output = vm.take_output();

        assert_eq!(handle, NotificationHandle(1));
        assert_eq!(command_index, 1);
        assert!(matches!(output, TakeOutput::Buffer(_)));
    }

    #[test]
    fn unresolved_sleep_completion_is_pending_until_notified() {
        let mut vm = CoreVm::new(start(), vec![], vec![], VmOptions::default());

        let handle = vm.sleep(10, Some("pause".into())).unwrap();
        let completion = vm.completion(handle).unwrap();
        let unknown = vm.completion(NotificationHandle(handle.0 + 1));

        assert!(completion.is_none());
        assert!(matches!(unknown, Err(VmError::NotificationUnknown(_))));
    }

    #[test]
    fn fragmented_input_and_ack_progress_without_resolving_before_commit() {
        let mut vm = CoreVm::new(start(), vec![], vec![], VmOptions::default());

        let handle = vm.run("side-effect".into()).unwrap();
        let _ = vm.progress(None).unwrap();
        vm.propose_run_completion(handle, RunExit::Success(b"ok".to_vec()))
            .unwrap();
        let completion_before = vm.completion(handle).unwrap().is_some();
        let codec = FrameCodec::default();
        let ack = codec
            .encode(&ServiceFrame::Ack(AckMessage {
                command_index: 0,
                committed: true,
                completion: Some(NotificationMessage {
                    completion_id: handle.0,
                    result: ValueOrFailure::Value {
                        bytes: b"ok".to_vec(),
                        content_type: "text/plain".into(),
                    },
                }),
            }))
            .unwrap();
        for byte in ack {
            vm.notify_input(&[byte]).unwrap();
        }
        let completion_after = vm.completion(handle).unwrap();

        assert!(!completion_before);
        assert!(completion_after.is_some());
    }

    #[test]
    fn strict_replay_mismatch_is_redacted() {
        let command = Command::Run {
            name: "private".into(),
            completion_id: 1,
            effect_id: "effect".into(),
        };
        let journal = vec![CommandMessage {
            index: 0,
            fingerprint: command.fingerprint(),
            command,
        }];
        let mut vm = CoreVm::new(start(), journal, vec![], VmOptions::default());

        let error = vm.sleep(1, None).unwrap_err();

        assert!(matches!(error, VmError::JournalMismatch { index: 0, .. }));
        assert!(!error.to_string().contains("private"));
    }

    #[test]
    fn output_backpressure_is_incremental() {
        let mut vm = CoreVm::new(start(), vec![], vec![], VmOptions::default());

        vm.output(ValueOrFailure::Void).unwrap();
        vm.end().unwrap();
        let first_output = vm.take_output();
        let second_output = vm.take_output();

        assert!(matches!(first_output, TakeOutput::Buffer(_)));
        assert!(matches!(second_output, TakeOutput::Buffer(_)));
    }
}
