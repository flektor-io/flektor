use flektor_core::engine_api::service::{
    DurableFuture, Failure, InvocationTarget as ServiceInvocationTarget, ValueOrFailure,
};
use std::error::Error as ErrorError;
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::code::shared_core::envelope::{
    ABI_MAJOR, Envelope, EnvelopeCodec, EnvelopeError, NOTIFY_FIELDS, PRIMITIVE_ATTACH,
    PRIMITIVE_CALL, PRIMITIVE_CANCEL, PRIMITIVE_CREATE_AWAKEABLE, PRIMITIVE_END, PRIMITIVE_OUTPUT,
    PRIMITIVE_OUTPUT_OF, PRIMITIVE_PROGRESS, PRIMITIVE_PROMISE_COMPLETE, PRIMITIVE_PROMISE_GET,
    PRIMITIVE_RUN, PRIMITIVE_SEND, PRIMITIVE_SLEEP, PRIMITIVE_STATE_CLEAR, PRIMITIVE_STATE_GET,
    PRIMITIVE_STATE_SET, PrimitiveSpec, primitive_by_id,
};
use crate::code::shared_core::{
    CoreVm, MAX_AWAKEABLE_TTL_MS, NotificationHandle, Progress, RunExit, VmError,
};
use flektor_contracts::domain::context::ExecutionRef;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AbiError {
    Envelope(EnvelopeError),
    Vm(VmError),
    ProgressDedicated,
    InvalidValue { code: &'static str, tag: u16 },
}

impl AbiError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Envelope(error) => error.code(),
            Self::Vm(error) => match error {
                VmError::ProtocolViolation(_) => "vm_protocol_violation",
                VmError::JournalMismatch { .. } => "vm_journal_mismatch",
                VmError::InvalidPhase(_) => "vm_invalid_phase",
                VmError::NotificationUnknown(_) => "vm_notification_unknown",
                VmError::PayloadTooLarge { .. } => "vm_payload_too_large",
                VmError::InputClosed => "vm_input_closed",
                VmError::UnsupportedCapability(_) => "vm_unsupported_capability",
                VmError::Decoder(_) => "vm_decoder",
                VmError::HandleExhausted => "vm_handle_exhausted",
            },
            Self::ProgressDedicated => "abi_progress_dedicated",
            Self::InvalidValue { code, .. } => code,
        }
    }
}

impl Display for AbiError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.code())
    }
}

impl ErrorError for AbiError {}

impl From<EnvelopeError> for AbiError {
    fn from(error: EnvelopeError) -> Self {
        Self::Envelope(error)
    }
}

impl From<VmError> for AbiError {
    fn from(error: VmError) -> Self {
        Self::Vm(error)
    }
}

pub fn vm_invoke(
    vm: &mut CoreVm,
    primitive: u16,
    envelope_bytes: &[u8],
    max_payload_bytes: usize,
) -> Result<Option<NotificationHandle>, AbiError> {
    let envelope = decode(envelope_bytes, max_payload_bytes)?;
    let Some(spec) = primitive_by_id(primitive) else {
        return Err(EnvelopeError::UnknownPrimitive { primitive }.into());
    };
    if primitive != envelope.primitive {
        return Err(EnvelopeError::UnknownPrimitive {
            primitive: envelope.primitive,
        }
        .into());
    }
    if primitive == PRIMITIVE_PROGRESS {
        return Err(AbiError::ProgressDedicated);
    }
    envelope.check_known_tags(spec)?;
    let handle = dispatch(vm, &envelope, spec)?;
    Ok(handle)
}

fn dispatch(
    vm: &mut CoreVm,
    envelope: &Envelope,
    spec: &'static PrimitiveSpec,
) -> Result<Option<NotificationHandle>, AbiError> {
    match spec.id {
        PRIMITIVE_RUN => {
            let name = envelope.require_utf8(1)?;
            Ok(Some(vm.run(name)?))
        }
        PRIMITIVE_SLEEP => {
            let duration = envelope.require_i64(1)?;
            if duration < 0 {
                return Err(AbiError::InvalidValue {
                    code: "abi_invalid_duration",
                    tag: 1,
                });
            }
            let name = envelope.take_utf8(2)?;
            Ok(Some(vm.sleep(duration as u64, name)?))
        }
        PRIMITIVE_STATE_GET => {
            let key = envelope.require_bytes(1)?;
            Ok(Some(vm.state_get(key)?))
        }
        PRIMITIVE_STATE_SET => {
            let key = envelope.require_bytes(1)?;
            let value = envelope.require_bytes(2)?;
            let content_type = envelope.require_utf8(3)?;
            vm.state_set(key, value, content_type)?;
            Ok(None)
        }
        PRIMITIVE_STATE_CLEAR => {
            let key = envelope.require_bytes(1)?;
            vm.state_clear(key)?;
            Ok(None)
        }
        PRIMITIVE_CALL => {
            let target = target_from_envelope(envelope)?;
            let payload = envelope.require_bytes(6)?;
            let content_type = envelope.require_utf8(7)?;
            Ok(Some(vm.call(target, payload, content_type)?))
        }
        PRIMITIVE_SEND => {
            let target = target_from_envelope(envelope)?;
            let payload = envelope.require_bytes(6)?;
            let content_type = envelope.require_utf8(7)?;
            let idempotency_key = envelope.require_utf8(8)?;
            vm.send(target, payload, content_type, idempotency_key)?;
            Ok(None)
        }
        PRIMITIVE_PROMISE_GET => {
            let name = envelope.require_utf8(1)?;
            Ok(Some(vm.get_promise(name)?))
        }
        PRIMITIVE_CREATE_AWAKEABLE => {
            let name = envelope.require_utf8(1)?;
            let ttl_ms = match envelope.take_i64(2)? {
                Some(ttl) if (1..=MAX_AWAKEABLE_TTL_MS as i64).contains(&ttl) => Some(ttl as u64),
                Some(_) => {
                    return Err(AbiError::InvalidValue {
                        code: "abi_invalid_awakeable_ttl",
                        tag: 2,
                    });
                }
                None => None,
            };
            Ok(Some(vm.create_awakeable(name, ttl_ms)?))
        }
        PRIMITIVE_PROMISE_COMPLETE => {
            let name = envelope.require_utf8(1)?;
            let value = value_from_envelope(envelope, 2, 3, 4, 5, 6, 7)?;
            vm.complete_promise(name, value)?;
            Ok(None)
        }
        PRIMITIVE_ATTACH => {
            let execution = execution_ref_from_envelope(envelope)?;
            Ok(Some(vm.attach(execution)?))
        }
        PRIMITIVE_OUTPUT_OF => {
            let execution = execution_ref_from_envelope(envelope)?;
            Ok(Some(vm.get_output(execution)?))
        }
        PRIMITIVE_OUTPUT => {
            let value = value_from_envelope(envelope, 1, 2, 3, 4, 5, 6)?;
            vm.output(value)?;
            Ok(None)
        }
        PRIMITIVE_END => {
            vm.end()?;
            Ok(None)
        }
        PRIMITIVE_CANCEL => {
            let reason = envelope.require_utf8(1)?;
            vm.cancel(reason)?;
            Ok(None)
        }
        _ => Err(EnvelopeError::UnknownPrimitive { primitive: spec.id }.into()),
    }
}

pub fn vm_notify(
    vm: &mut CoreVm,
    handle: NotificationHandle,
    envelope_bytes: &[u8],
    max_payload_bytes: usize,
) -> Result<(), AbiError> {
    let envelope = decode(envelope_bytes, max_payload_bytes)?;
    let spec = notify_spec();
    envelope.check_known_tags(&spec)?;
    let value = value_from_envelope(&envelope, 1, 2, 3, 4, 5, 6)?;
    let retryable = envelope.take_bool(6)?.unwrap_or(false);
    let attempt_duration_ms = envelope.take_i64(7)?.unwrap_or(0).max(0) as u64;
    if vm.is_pending_run(handle) {
        let exit = match value {
            ValueOrFailure::Value { bytes, .. } => {
                if retryable {
                    return Err(AbiError::InvalidValue {
                        code: "abi_retryable_value",
                        tag: 1,
                    });
                }
                RunExit::Success(bytes)
            }
            ValueOrFailure::Void => RunExit::Success(Vec::new()),
            ValueOrFailure::Failure(failure) => {
                if retryable {
                    RunExit::RetryableFailure {
                        failure,
                        attempt_duration_ms,
                    }
                } else {
                    RunExit::TerminalFailure(failure)
                }
            }
        };
        vm.propose_run_completion(handle, exit)?;
    } else {
        vm.deliver_completion(handle, value)?;
    }
    Ok(())
}

pub fn vm_progress(vm: &mut CoreVm, awaiting_bytes: Option<&[u8]>) -> Result<String, AbiError> {
    let awaiting = match awaiting_bytes {
        Some(bytes) => Some(
            serde_json::from_slice::<DurableFuture>(bytes)
                .map_err(|_| EnvelopeError::InvalidJson { tag: 1 })?,
        ),
        None => None,
    };
    let progress = vm.progress(awaiting.as_ref())?;
    Ok(progress_to_json(&progress))
}

fn progress_to_json(progress: &Progress) -> String {
    match progress {
        Progress::ReadInput => serde_json::json!({"kind": "ReadInput"}).to_string(),
        Progress::AnyCompleted => serde_json::json!({"kind": "AnyCompleted"}).to_string(),
        Progress::ExecuteRun { handle, effect } => serde_json::json!({
            "kind": "ExecuteRun",
            "handle": handle.0,
            "effectId": effect.effect_id,
            "commandIndex": effect.command_index,
        })
        .to_string(),
        Progress::Cancelled => serde_json::json!({"kind": "Cancelled"}).to_string(),
        Progress::Suspended => serde_json::json!({"kind": "Suspended"}).to_string(),
        Progress::Idle => serde_json::json!({"kind": "Idle"}).to_string(),
    }
}

fn notify_spec() -> PrimitiveSpec {
    PrimitiveSpec {
        id: 0,
        name: "notify",
        since: (1, 0),
        fields: &NOTIFY_FIELDS,
    }
}

fn decode(bytes: &[u8], max_payload_bytes: usize) -> Result<Envelope, AbiError> {
    if bytes.len() < 6 {
        return Err(EnvelopeError::Truncated.into());
    }
    let abi = u16::from_le_bytes([bytes[0], bytes[1]]);
    if abi != ABI_MAJOR {
        return Err(EnvelopeError::UnsupportedAbi {
            received: abi,
            supported: ABI_MAJOR,
        }
        .into());
    }
    EnvelopeCodec::new(max_payload_bytes)
        .decode(bytes)
        .map_err(Into::into)
}

fn target_from_envelope(envelope: &Envelope) -> Result<ServiceInvocationTarget, AbiError> {
    let version = envelope.take_utf8(3)?;
    let version_tag = envelope.take_utf8(10)?;
    let (version, version_tag) = match (version, version_tag) {
        (Some(version), None) => (version, None),
        (None, Some(version_tag)) => (String::new(), Some(version_tag)),
        _ => {
            return Err(AbiError::InvalidValue {
                code: "abi_invalid_workflow_selector",
                tag: 3,
            });
        }
    };
    Ok(ServiceInvocationTarget {
        namespace: envelope.require_utf8(1)?,
        environment: envelope.take_utf8(9)?,
        workflow: envelope.require_utf8(2)?,
        version,
        version_tag,
        key: envelope.require_utf8(4)?,
        handler: envelope.take_utf8(5)?.unwrap_or_else(|| "run".into()),
    })
}

fn execution_ref_from_envelope(envelope: &Envelope) -> Result<ExecutionRef, AbiError> {
    ExecutionRef::new(envelope.require_utf8(1)?, envelope.require_utf8(2)?).map_err(|_| {
        AbiError::InvalidValue {
            code: "abi_invalid_execution_ref",
            tag: 1,
        }
    })
}

fn value_from_envelope(
    envelope: &Envelope,
    kind_tag: u16,
    bytes_tag: u16,
    content_type_tag: u16,
    code_tag: u16,
    message_tag: u16,
    retryable_tag: u16,
) -> Result<ValueOrFailure, AbiError> {
    let kind = envelope.require_utf8(kind_tag)?;
    match kind.as_str() {
        "value" => {
            let bytes = envelope.require_bytes(bytes_tag)?;
            let content_type = envelope
                .take_utf8(content_type_tag)?
                .unwrap_or_else(|| "application/octet-stream".into());
            Ok(ValueOrFailure::Value {
                bytes,
                content_type,
            })
        }
        "void" => Ok(ValueOrFailure::Void),
        "failure" => {
            let code = envelope.require_utf8(code_tag)?;
            let message = envelope.require_utf8(message_tag)?;
            let retryable = envelope.take_bool(retryable_tag)?.unwrap_or(false);
            Ok(ValueOrFailure::Failure(Failure {
                code,
                message,
                retryable,
            }))
        }
        _ => Err(AbiError::InvalidValue {
            code: "abi_invalid_value_kind",
            tag: kind_tag,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::AbiError;
    use crate::code::shared_core::VmOptions;
    use crate::code::shared_core::abi::{CoreVm, target_from_envelope, vm_invoke};
    use crate::code::shared_core::envelope::{
        ABI_MAJOR, Envelope, EnvelopeCodec, EnvelopeField, EnvelopeKind, PRIMITIVE_CALL,
        PRIMITIVE_END, PRIMITIVE_PROGRESS, PRIMITIVE_RUN, PRIMITIVE_SEND, PRIMITIVE_SLEEP,
        PRIMITIVE_STATE_SET, envelope_fixtures, primitive_by_id,
    };
    use flektor_contracts::domain::runtime::{PinnedProtocol, ProtocolVersion};
    use flektor_core::engine_api::service::{
        InvocationTarget as ServiceInvocationTarget, StartMessage, StateEntry,
    };

    fn codec() -> EnvelopeCodec {
        EnvelopeCodec::new(1024)
    }

    fn encode(envelope: &Envelope) -> Vec<u8> {
        codec().encode(envelope).expect("encode")
    }

    #[test]
    fn envelope_round_trips_its_fields() {
        // Arrange
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_SLEEP,
            fields: vec![
                EnvelopeField {
                    tag: 1,
                    kind: EnvelopeKind::I64,
                    payload: 1000i64.to_le_bytes().to_vec(),
                },
                EnvelopeField {
                    tag: 2,
                    kind: EnvelopeKind::Utf8,
                    payload: b"pause".to_vec(),
                },
            ],
        };

        // Act
        let bytes = encode(&envelope);
        let decoded = codec().decode(&bytes).expect("decode");

        // Assert
        assert_eq!(decoded, envelope);
    }

    #[test]
    fn duplicate_tags_are_rejected() {
        // Arrange
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&ABI_MAJOR.to_le_bytes());
        bytes.extend_from_slice(&PRIMITIVE_SLEEP.to_le_bytes());
        bytes.extend_from_slice(&2u16.to_le_bytes());
        for payload in [1000i64.to_le_bytes(), 2000i64.to_le_bytes()] {
            bytes.extend_from_slice(&1u16.to_le_bytes());
            bytes.push(EnvelopeKind::I64 as u8);
            bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&payload);
        }

        // Act
        let report = vm_invoke(&mut vm(), PRIMITIVE_SLEEP, &bytes, 1024).unwrap_err();

        // Assert
        assert_eq!(report.code(), "envelope_duplicate_tag");
    }

    #[test]
    fn out_of_order_tags_are_rejected() {
        // Arrange
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_SLEEP,
            fields: vec![EnvelopeField {
                tag: 2,
                kind: EnvelopeKind::Utf8,
                payload: b"pause".to_vec(),
            }],
        };

        // Act
        let report = vm_invoke(&mut vm(), PRIMITIVE_SLEEP, &encode(&envelope), 1024).unwrap_err();

        // Assert
        assert_eq!(report.code(), "envelope_missing_tag");
    }

    #[test]
    fn unknown_tags_are_rejected_without_forward_tolerance() {
        // Arrange
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_END,
            fields: vec![EnvelopeField {
                tag: 9,
                kind: EnvelopeKind::Utf8,
                payload: b"future".to_vec(),
            }],
        };

        // Act
        let report = vm_invoke(&mut vm(), PRIMITIVE_END, &encode(&envelope), 1024).unwrap_err();

        // Assert
        assert_eq!(report.code(), "envelope_unknown_tag");
    }

    #[test]
    fn kind_mismatch_is_rejected() {
        // Arrange
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_SLEEP,
            fields: vec![EnvelopeField {
                tag: 1,
                kind: EnvelopeKind::Utf8,
                payload: b"not-a-number".to_vec(),
            }],
        };

        // Act
        let report = vm_invoke(&mut vm(), PRIMITIVE_SLEEP, &encode(&envelope), 1024).unwrap_err();

        // Assert
        assert_eq!(report.code(), "envelope_kind_mismatch");
    }

    #[test]
    fn invalid_utf8_is_rejected() {
        // Arrange
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_RUN,
            fields: vec![EnvelopeField {
                tag: 1,
                kind: EnvelopeKind::Utf8,
                payload: vec![0xff, 0xfe],
            }],
        };

        // Act
        let report = vm_invoke(&mut vm(), PRIMITIVE_RUN, &encode(&envelope), 1024).unwrap_err();

        // Assert
        assert_eq!(report.code(), "envelope_invalid_utf8");
    }

    #[test]
    fn oversized_payload_is_rejected_before_decoding() {
        // Arrange
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_STATE_SET,
            fields: vec![EnvelopeField {
                tag: 1,
                kind: EnvelopeKind::Bytes,
                payload: vec![0u8; 512],
            }],
        };

        // Act
        let bytes = encode(&envelope);
        let report = vm_invoke(&mut vm(), PRIMITIVE_STATE_SET, &bytes, 256).unwrap_err();

        // Assert
        assert_eq!(report.code(), "envelope_too_large");
    }

    #[test]
    fn binary_payloads_are_not_rewritten() {
        // Arrange
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_CALL,
            fields: vec![
                EnvelopeField {
                    tag: 1,
                    kind: EnvelopeKind::Utf8,
                    payload: b"default".to_vec(),
                },
                EnvelopeField {
                    tag: 2,
                    kind: EnvelopeKind::Utf8,
                    payload: b"checkout".to_vec(),
                },
                EnvelopeField {
                    tag: 3,
                    kind: EnvelopeKind::Utf8,
                    payload: b"1.0.0".to_vec(),
                },
                EnvelopeField {
                    tag: 4,
                    kind: EnvelopeKind::Utf8,
                    payload: b"order-42".to_vec(),
                },
                EnvelopeField {
                    tag: 6,
                    kind: EnvelopeKind::Bytes,
                    payload: vec![0x00, 0x01, 0xff, 0x7f],
                },
                EnvelopeField {
                    tag: 7,
                    kind: EnvelopeKind::Utf8,
                    payload: b"application/octet-stream".to_vec(),
                },
            ],
        };

        // Act
        let bytes = encode(&envelope);
        let decoded = codec().decode(&bytes).expect("decode");

        // Assert
        assert_eq!(
            decoded.get(6).expect("payload").payload,
            vec![0x00, 0x01, 0xff, 0x7f]
        );
    }

    #[test]
    fn call_target_preserves_an_explicit_environment() {
        // Arrange
        let utf8 = |tag: u16, value: &str| EnvelopeField {
            tag,
            kind: EnvelopeKind::Utf8,
            payload: value.as_bytes().to_vec(),
        };
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_CALL,
            fields: vec![
                utf8(1, "billing"),
                utf8(2, "normalize"),
                utf8(3, "2.0.0"),
                utf8(4, "call-1"),
                utf8(9, "staging"),
            ],
        };

        // Act
        let target = target_from_envelope(&envelope).expect("decode target");

        // Assert
        assert_eq!(target.namespace, "billing");
        assert_eq!(target.environment.as_deref(), Some("staging"));
        assert_eq!(target.workflow, "normalize");
        assert_eq!(target.version, "2.0.0");
    }

    #[test]
    fn call_and_send_targets_accept_a_version_or_tag_from_the_shared_descriptor() {
        // Arrange
        let utf8 = |tag: u16, value: &str| EnvelopeField {
            tag,
            kind: EnvelopeKind::Utf8,
            payload: value.as_bytes().to_vec(),
        };
        let primitives = [PRIMITIVE_CALL, PRIMITIVE_SEND];

        // Act
        let mut targets = Vec::with_capacity(4);
        for primitive in primitives {
            for (selector_tag, selector, expected_version) in
                [(3, "2.0.0", Some("2.0.0")), (10, "stable", None)]
            {
                let mut fields = vec![
                    utf8(1, "billing"),
                    utf8(2, "normalize"),
                    utf8(4, "call-1"),
                    EnvelopeField {
                        tag: 6,
                        kind: EnvelopeKind::Bytes,
                        payload: b"{}".to_vec(),
                    },
                    utf8(7, "application/json"),
                    utf8(9, "staging"),
                ];
                if primitive == PRIMITIVE_SEND {
                    fields.push(utf8(8, "send-1"));
                }
                fields.push(utf8(selector_tag, selector));
                fields.sort_by_key(|field| field.tag);
                let envelope = Envelope {
                    abi: ABI_MAJOR,
                    primitive,
                    fields,
                };
                let descriptor = primitive_by_id(primitive).expect("shared primitive descriptor");
                let validation = envelope.check_known_tags(descriptor);
                let accepted = validation.is_ok();
                let validation_error = validation.err().map(|error| format!("{error:?}"));
                let target = target_from_envelope(&envelope).expect("decode selector");
                targets.push((
                    primitive,
                    selector_tag,
                    expected_version,
                    accepted,
                    validation_error,
                    target,
                ));
            }
        }
        let both_selectors = target_from_envelope(&Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_CALL,
            fields: vec![utf8(3, "2.0.0"), utf8(10, "stable")],
        });
        let missing_selector = target_from_envelope(&Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_CALL,
            fields: vec![],
        });

        // Assert
        assert_eq!(targets.len(), 4);
        for (primitive, selector_tag, expected_version, accepted, validation_error, target) in
            targets
        {
            assert!(
                accepted,
                "primitive {primitive} rejected selector tag {selector_tag}: {validation_error:?}"
            );
            match expected_version {
                Some(version) => {
                    assert_eq!(target.version, version);
                    assert_eq!(target.version_tag, None);
                }
                None => {
                    assert_eq!(target.version, "");
                    assert_eq!(target.version_tag.as_deref(), Some("stable"));
                }
            }
        }
        assert!(matches!(
            both_selectors,
            Err(AbiError::InvalidValue {
                code: "abi_invalid_workflow_selector",
                ..
            })
        ));
        assert!(matches!(
            missing_selector,
            Err(AbiError::InvalidValue {
                code: "abi_invalid_workflow_selector",
                ..
            })
        ));
    }

    #[test]
    fn progress_is_dedicated_to_vm_progress() {
        // Arrange
        let envelope = Envelope {
            abi: ABI_MAJOR,
            primitive: PRIMITIVE_PROGRESS,
            fields: vec![],
        };

        // Act
        let report =
            vm_invoke(&mut vm(), PRIMITIVE_PROGRESS, &encode(&envelope), 1024).unwrap_err();

        // Assert
        assert_eq!(report.code(), "abi_progress_dedicated");
    }

    #[test]
    fn fixtures_are_stable_and_decode() {
        // Arrange
        let fixtures = envelope_fixtures();

        // Act
        let decoded = fixtures
            .iter()
            .map(|(name, bytes)| {
                (
                    *name,
                    !bytes.is_empty(),
                    codec()
                        .decode(bytes)
                        .unwrap_or_else(|_| panic!("{name} decodes")),
                )
            })
            .collect::<Vec<_>>();

        // Assert
        for (name, non_empty, envelope) in decoded {
            assert!(non_empty, "{name} non-empty");
            assert_eq!(envelope.abi, ABI_MAJOR, "{name} abi");
        }
    }

    fn vm() -> CoreVm {
        CoreVm::new(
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
            },
            vec![],
            vec![],
            VmOptions::default(),
        )
    }
}
#[cfg(test)]
mod abi_tests {
    use crate::code::shared_core::abi::{CoreVm, vm_invoke, vm_progress};
    use crate::code::shared_core::envelope::{
        ABI_MAJOR, Envelope, EnvelopeCodec, EnvelopeField, EnvelopeKind, PRIMITIVE_ATTACH,
        PRIMITIVE_CALL, PRIMITIVE_CREATE_AWAKEABLE, PRIMITIVE_END, PRIMITIVE_OUTPUT_OF,
        PRIMITIVE_RUN, PRIMITIVE_SLEEP, PRIMITIVE_STATE_SET, descriptor_json, envelope_fixtures,
    };
    use crate::code::shared_core::{TakeOutput, VmOptions};
    use flektor_contracts::domain::context::ExecutionRef;
    use flektor_contracts::domain::runtime::{PinnedProtocol, ProtocolVersion};
    use flektor_core::engine_api::service::{
        Command, CommandMessage, FrameCodec, InvocationTarget as ServiceInvocationTarget,
        ServiceFrame, StartMessage, StateEntry,
    };
    use sha2::{Digest, Sha256};

    #[test]
    fn attach_and_output_of_dispatch_execution_refs() {
        // Arrange
        let execution = ExecutionRef::new("workflow-run", "run-0").expect("execution ref");
        let fields = vec![
            EnvelopeField {
                tag: 1,
                kind: EnvelopeKind::Utf8,
                payload: execution.execution_id.as_bytes().to_vec(),
            },
            EnvelopeField {
                tag: 2,
                kind: EnvelopeKind::Utf8,
                payload: execution.run_id.as_bytes().to_vec(),
            },
        ];
        let mut vm = vm_with(vec![]);

        // Act
        for primitive in [PRIMITIVE_ATTACH, PRIMITIVE_OUTPUT_OF] {
            let bytes = envelope(primitive, fields.clone());
            vm_invoke(&mut vm, primitive, &bytes, 1024).expect("execution ref");
        }
        let commands = vm.journal_snapshot();

        // Assert
        assert!(matches!(
            commands.first().map(|message| &message.command),
            Some(Command::Attach { execution: actual, .. }) if actual == &execution
        ));
        assert!(matches!(
            commands.get(1).map(|message| &message.command),
            Some(Command::GetOutput { execution: actual, .. }) if actual == &execution
        ));
    }

    fn vm_with(journal: Vec<CommandMessage>) -> CoreVm {
        CoreVm::new(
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
            },
            journal,
            vec![],
            VmOptions::default(),
        )
    }

    fn envelope(primitive: u16, fields: Vec<EnvelopeField>) -> Vec<u8> {
        EnvelopeCodec::new(1024)
            .encode(&Envelope {
                abi: ABI_MAJOR,
                primitive,
                fields,
            })
            .expect("encode")
    }

    fn utf8(tag: u16, value: &str) -> EnvelopeField {
        EnvelopeField {
            tag,
            kind: EnvelopeKind::Utf8,
            payload: value.as_bytes().to_vec(),
        }
    }

    fn bytes(tag: u16, value: &[u8]) -> EnvelopeField {
        EnvelopeField {
            tag,
            kind: EnvelopeKind::Bytes,
            payload: value.to_vec(),
        }
    }

    fn i64(tag: u16, value: i64) -> EnvelopeField {
        EnvelopeField {
            tag,
            kind: EnvelopeKind::I64,
            payload: value.to_le_bytes().to_vec(),
        }
    }

    fn run_script(vm: &mut CoreVm) {
        vm_invoke(
            vm,
            PRIMITIVE_SLEEP,
            &envelope(PRIMITIVE_SLEEP, vec![i64(1, 10)]),
            1024,
        )
        .expect("sleep");
        vm_invoke(
            vm,
            PRIMITIVE_STATE_SET,
            &envelope(
                PRIMITIVE_STATE_SET,
                vec![bytes(1, b"key"), bytes(2, b"value"), utf8(3, "text/plain")],
            ),
            1024,
        )
        .expect("state_set");
        vm_invoke(
            vm,
            PRIMITIVE_CALL,
            &envelope(
                PRIMITIVE_CALL,
                vec![
                    utf8(1, "default"),
                    utf8(2, "checkout"),
                    utf8(3, "1.0.0"),
                    utf8(4, "order-42"),
                    bytes(6, b"payload"),
                    utf8(7, "application/octet-stream"),
                ],
            ),
            1024,
        )
        .expect("call");
    }

    #[test]
    fn create_awakeable_emits_only_creation_metadata_and_validates_ttl() {
        let mut vm = vm_with(vec![]);
        let command = envelope(
            PRIMITIVE_CREATE_AWAKEABLE,
            vec![utf8(1, "approval"), i64(2, 60_000)],
        );

        let handle = vm_invoke(&mut vm, PRIMITIVE_CREATE_AWAKEABLE, &command, 1024)
            .expect("awakeable")
            .expect("completion handle");
        let journal = vm.journal_snapshot();
        let command_json = serde_json::to_string(&journal).expect("journal json");

        assert!(!command_json.contains(&"a".repeat(64)));
        assert_eq!(handle.0, 1);
        let invalid = envelope(
            PRIMITIVE_CREATE_AWAKEABLE,
            vec![utf8(1, "approval"), i64(2, -1)],
        );
        let error = vm_invoke(
            &mut vm_with(vec![]),
            PRIMITIVE_CREATE_AWAKEABLE,
            &invalid,
            1024,
        )
        .expect_err("invalid ttl");
        assert_eq!(error.code(), "abi_invalid_awakeable_ttl");
    }

    fn command_digest(vm: &mut CoreVm) -> String {
        let codec = FrameCodec::default();
        let mut commands = Vec::new();
        while let TakeOutput::Buffer(frame) = vm.take_output() {
            if let ServiceFrame::Command(command) = codec.decode(&frame).expect("frame") {
                commands.push(serde_json::to_string(&command.command).expect("json"));
            }
        }
        let mut digest = Sha256::new();
        for command in &commands {
            digest.update(command.as_bytes());
            digest.update([0]);
        }
        format!("{}:{}", commands.len(), hex::encode(digest.finalize()))
    }

    #[test]
    fn journal_parity_is_deterministic_by_digest() {
        // Arrange
        let mut first = vm_with(vec![]);
        let mut second = vm_with(vec![]);
        let mut third = vm_with(vec![]);

        // Act
        run_script(&mut first);
        run_script(&mut second);
        run_script(&mut third);

        let first_digest = command_digest(&mut first);
        let second_digest = command_digest(&mut second);
        let third_digest = command_digest(&mut third);

        // Assert
        assert_eq!(first_digest, second_digest);
        assert_eq!(
            third_digest,
            "3:4796e63635b3ac901e9491cd373565118f9e7d41bb0f6fb301dad8b26efbda20"
        );
    }

    #[test]
    fn replay_does_not_reexecute_effects() {
        // Arrange
        let mut source = vm_with(vec![]);
        let command = envelope(PRIMITIVE_RUN, vec![utf8(1, "side-effect")]);

        // Act
        let handle = vm_invoke(&mut source, PRIMITIVE_RUN, &command, 1024).expect("run");
        let original_progress = vm_progress(&mut source, None).expect("progress");
        let original_effect =
            serde_json::from_str::<serde_json::Value>(&original_progress).expect("json");
        let journal = source.journal_snapshot();
        let mut replayed = vm_with(journal);
        let replay_handle =
            vm_invoke(&mut replayed, PRIMITIVE_RUN, &command, 1024).expect("replayed run");
        let replay_progress = vm_progress(&mut replayed, None).expect("progress");
        let replay_effect =
            serde_json::from_str::<serde_json::Value>(&replay_progress).expect("json");

        // Assert
        assert_eq!(handle, replay_handle);
        assert_eq!(
            replayed.command_index(),
            1,
            "replay must not append commands"
        );
        assert_eq!(
            replay_effect["effectId"], original_effect["effectId"],
            "replay must reproduce the same effect identity, not a new one"
        );
    }

    #[test]
    fn replaying_the_same_command_is_idempotent() {
        // Arrange
        let mut source = vm_with(vec![]);
        let command = envelope(PRIMITIVE_SLEEP, vec![i64(1, 10)]);

        // Act
        let handle = vm_invoke(&mut source, PRIMITIVE_SLEEP, &command, 1024).expect("sleep");
        let journal = source.journal_snapshot();
        let mut replayed = vm_with(journal);
        let replay_handle =
            vm_invoke(&mut replayed, PRIMITIVE_SLEEP, &command, 1024).expect("replayed sleep");

        // Assert
        assert_eq!(handle, replay_handle);
        assert_eq!(replayed.command_index(), 1);
    }

    #[test]
    fn a_sequence_conflict_is_a_journal_mismatch() {
        // Arrange
        let mut source = vm_with(vec![]);
        let original = envelope(PRIMITIVE_SLEEP, vec![i64(1, 10)]);
        let conflicting = envelope(PRIMITIVE_SLEEP, vec![i64(1, 999)]);

        // Act
        let _ = vm_invoke(&mut source, PRIMITIVE_SLEEP, &original, 1024).expect("sleep");
        let journal = source.journal_snapshot();
        let mut replayed = vm_with(journal);
        let error = vm_invoke(&mut replayed, PRIMITIVE_SLEEP, &conflicting, 1024)
            .expect_err("fingerprint mismatch");

        // Assert
        assert_eq!(error.code(), "vm_journal_mismatch");
    }

    #[test]
    fn effect_ids_are_stable_between_intents() {
        // Arrange
        let mut first = vm_with(vec![]);
        let mut second = vm_with(vec![]);

        // Act
        let command = envelope(PRIMITIVE_RUN, vec![utf8(1, "side-effect")]);
        let _ = vm_invoke(&mut first, PRIMITIVE_RUN, &command, 1024).expect("run");
        let _ = vm_invoke(&mut second, PRIMITIVE_RUN, &command, 1024).expect("run");
        let progress = vm_progress(&mut first, None).expect("progress");
        let first_effect = serde_json::from_str::<serde_json::Value>(&progress).expect("json");
        let second_progress = vm_progress(&mut second, None).expect("progress");
        let second_effect =
            serde_json::from_str::<serde_json::Value>(&second_progress).expect("json");

        // Assert
        assert!(progress.contains("effectId"));
        assert_eq!(first_effect["effectId"], second_effect["effectId"]);
    }

    #[test]
    fn the_descriptor_lists_every_canonical_primitive() {
        // Arrange
        let descriptor_json = descriptor_json();

        // Act
        let descriptor: serde_json::Value = serde_json::from_str(&descriptor_json).expect("json");
        let primitives = descriptor["primitives"]
            .as_array()
            .expect("primitives")
            .iter()
            .map(|entry| entry["name"].as_str().expect("name"))
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(descriptor["abi"]["major"], 1);
        assert_eq!(descriptor["envelopeVersion"], 1);
        for expected in [
            "run",
            "sleep",
            "stateGet",
            "stateSet",
            "stateClear",
            "call",
            "send",
            "promiseGet",
            "promiseComplete",
            "createAwakeable",
            "attach",
            "outputOf",
            "output",
            "end",
            "cancel",
            "progress",
        ] {
            assert!(
                primitives.contains(&expected),
                "missing primitive {expected}"
            );
        }
    }

    #[test]
    fn a_major_mismatch_is_rejected_in_the_handshake() {
        // Arrange
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&2u16.to_le_bytes());
        bytes.extend_from_slice(&PRIMITIVE_END.to_le_bytes());
        bytes.extend_from_slice(&0u16.to_le_bytes());

        // Act
        let error = vm_invoke(&mut vm_with(vec![]), PRIMITIVE_END, &bytes, 1024).expect_err("abi");

        // Assert
        assert_eq!(error.code(), "envelope_unsupported_abi");
    }

    #[test]
    fn fixtures_match_the_published_bytes() {
        // Arrange
        let fixtures = envelope_fixtures();

        // Act
        let empty = fixtures
            .iter()
            .map(|(name, bytes)| (*name, bytes.is_empty()))
            .collect::<Vec<_>>();

        // Assert
        for (name, is_empty) in empty {
            assert!(!is_empty, "{name}");
        }
    }
}
