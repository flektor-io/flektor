use std::collections::BTreeSet;

pub use crate::domain::extension::{
    Command, CommandFingerprint, CommandMessage, Failure, InvocationTarget, NotificationMessage,
    ValueOrFailure,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub const SERVICE_PROTOCOL: &str = "flektor.service.v1";
pub const SERVICE_SCHEMA_VERSION: u16 = 1;
pub const FRAME_HEADER_BYTES: usize = 12;
pub const DEFAULT_MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 2 * 1024 * 1024;
pub const DEFAULT_MAX_JOURNAL_ENTRIES: usize = 100_000;
pub const DEFAULT_MAX_FUTURE_DEPTH: usize = 64;
pub const DEFAULT_MAX_FUTURE_FANOUT: usize = 256;

pub struct ServiceProtocol;

pub use crate::domain::runtime::{
    MIN_INFLIGHT, NegotiatedProtocol, PinnedProtocol, ProtocolCapability, ProtocolError,
    ProtocolVersion, ResumePolicy, VersionRange,
};

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[repr(u16)]
pub enum FrameKind {
    #[default]
    Start = 1,
    Command = 2,
    Notification = 3,
    Ack = 4,
    Suspend = 5,
    End = 6,
    Negotiate = 7,
}

impl TryFrom<u16> for FrameKind {
    type Error = CodecError;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Start),
            2 => Ok(Self::Command),
            3 => Ok(Self::Notification),
            4 => Ok(Self::Ack),
            5 => Ok(Self::Suspend),
            6 => Ok(Self::End),
            7 => Ok(Self::Negotiate),
            other => Err(CodecError::UnknownFrameKind(other)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "body", rename_all = "snake_case")]
pub enum ServiceFrame {
    Start(StartMessage),
    Command(CommandMessage),
    Notification(NotificationMessage),
    Ack(AckMessage),
    Suspend(SuspendMessage),
    End(EndMessage),
    Negotiate(NegotiateMessage),
}

impl ServiceFrame {
    pub const fn kind(&self) -> FrameKind {
        match self {
            Self::Start(_) => FrameKind::Start,
            Self::Command(_) => FrameKind::Command,
            Self::Notification(_) => FrameKind::Notification,
            Self::Ack(_) => FrameKind::Ack,
            Self::Suspend(_) => FrameKind::Suspend,
            Self::End(_) => FrameKind::End,
            Self::Negotiate(_) => FrameKind::Negotiate,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartMessage {
    pub invocation_id: String,
    pub debug_id: String,
    pub target: InvocationTarget,
    pub key: String,
    pub known_entries: u32,
    #[serde(default)]
    pub state: Vec<StateEntry>,
    #[serde(default)]
    pub partial_state: bool,
    pub random_seed: u64,
    #[serde(default)]
    pub idempotency_key: String,
    pub protocol: PinnedProtocol,
    #[serde(default)]
    pub code_revision: String,
    #[serde(default)]
    pub deployment_id: Option<String>,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StateEntry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    #[serde(default)]
    pub content_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AckMessage {
    pub command_index: u32,
    pub committed: bool,
    #[serde(default)]
    pub completion: Option<NotificationMessage>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SuspendMessage {
    pub future: DurableFuture,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EndMessage {
    pub output: ValueOrFailure,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NegotiateMessage {
    pub client_range: VersionRange,
    pub capabilities: BTreeSet<ProtocolCapability>,
    #[serde(default)]
    pub handshake: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "future", rename_all = "snake_case")]
pub enum DurableFuture {
    Completion {
        id: u32,
    },
    Signal {
        name: String,
    },
    All {
        children: Vec<DurableFuture>,
    },
    FirstCompleted {
        children: Vec<DurableFuture>,
    },
    FirstSucceeded {
        children: Vec<DurableFuture>,
    },
    Quorum {
        required: u32,
        children: Vec<DurableFuture>,
    },
}

impl DurableFuture {
    pub fn validate(&self, depth: usize, limits: &ServiceLimits) -> Result<(), LimitError> {
        if depth > limits.max_future_depth {
            return Err(LimitError::FutureDepth {
                max: limits.max_future_depth,
            });
        }
        match self {
            Self::Completion { .. } | Self::Signal { .. } => Ok(()),
            Self::All { children }
            | Self::FirstCompleted { children }
            | Self::FirstSucceeded { children } => validate_children(children, depth, limits),
            Self::Quorum { required, children } => {
                if *required == 0 || *required as usize > children.len() {
                    return Err(LimitError::InvalidQuorum);
                }
                validate_children(children, depth, limits)
            }
        }
    }
}

fn validate_children(
    children: &[DurableFuture],
    depth: usize,
    limits: &ServiceLimits,
) -> Result<(), LimitError> {
    if children.len() > limits.max_future_fanout {
        return Err(LimitError::FutureFanout {
            max: limits.max_future_fanout,
        });
    }
    for child in children {
        child.validate(depth + 1, limits)?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceLimits {
    pub max_frame_bytes: usize,
    pub max_payload_bytes: usize,
    pub max_journal_entries: usize,
    pub max_future_depth: usize,
    pub max_future_fanout: usize,
}

impl Default for ServiceLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_payload_bytes: DEFAULT_MAX_PAYLOAD_BYTES,
            max_journal_entries: DEFAULT_MAX_JOURNAL_ENTRIES,
            max_future_depth: DEFAULT_MAX_FUTURE_DEPTH,
            max_future_fanout: DEFAULT_MAX_FUTURE_FANOUT,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LimitError {
    #[error("service frame exceeds {max} bytes")]
    FrameTooLarge { max: usize },
    #[error("service payload exceeds {max} bytes")]
    PayloadTooLarge { max: usize },
    #[error("future depth exceeds {max}")]
    FutureDepth { max: usize },
    #[error("future fan-out exceeds {max}")]
    FutureFanout { max: usize },
    #[error("future quorum is invalid")]
    InvalidQuorum,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CodecError {
    #[error("truncated service frame")]
    Truncated,
    #[error("invalid service frame magic")]
    InvalidMagic,
    #[error("unsupported service schema version {0}")]
    UnsupportedSchema(u16),
    #[error("unknown service frame kind {0}")]
    UnknownFrameKind(u16),
    #[error("service frame length is invalid")]
    InvalidLength,
    #[error("service frame is too large")]
    FrameTooLarge,
    #[error("invalid service frame payload: <redacted>")]
    InvalidPayload(String),
}

#[cfg(test)]
pub(super) use super::codec::{FrameCodec, FrameDecoder};

impl ServiceProtocol {
    pub fn negotiate_capabilities(
        client_range: VersionRange,
        server_range: VersionRange,
        client: &BTreeSet<ProtocolCapability>,
        server: &BTreeSet<ProtocolCapability>,
    ) -> Result<NegotiatedProtocol, ProtocolError> {
        NegotiatedProtocol::negotiate(client_range, server_range, client, server)
    }

    pub fn protocol_version() -> ProtocolVersion {
        ProtocolVersion::V1
    }

    pub fn redact_payload_fingerprint(fingerprint: &CommandFingerprint) -> String {
        format!("sha256:{}", hex_bytes(&fingerprint.semantic_payload_sha256))
    }
}

fn hex_bytes(bytes: &[u8]) -> String {
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push_str(&format!("{byte:02x}"));
    }
    result
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunExitKind {
    Success,
    TerminalFailure,
    RetryableFailure,
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use crate::domain::runtime::{
        PinnedProtocol, ProtocolCapability, ProtocolVersion, VersionRange,
    };
    use crate::service::protocol::{
        AckMessage, CodecError, Command, CommandMessage, DurableFuture, EndMessage,
        FRAME_HEADER_BYTES, Failure, FrameCodec, FrameDecoder, FrameKind, InvocationTarget,
        LimitError, NegotiateMessage, NotificationMessage, ServiceFrame, ServiceLimits,
        ServiceProtocol, StartMessage, SuspendMessage, ValueOrFailure,
    };
    use std::collections::BTreeSet;
    use std::panic::catch_unwind as PanicCatchUnwind;

    fn raw_frame(version: u16, kind: u16, payload: &[u8], declared_length: Option<u32>) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(FRAME_HEADER_BYTES + payload.len());
        bytes.extend_from_slice(&FrameCodec::MAGIC);
        bytes.extend_from_slice(&version.to_be_bytes());
        bytes.extend_from_slice(&kind.to_be_bytes());
        bytes.extend_from_slice(
            &declared_length
                .unwrap_or(payload.len() as u32)
                .to_be_bytes(),
        );
        bytes.extend_from_slice(payload);
        bytes
    }

    fn start() -> ServiceFrame {
        ServiceFrame::Start(StartMessage {
            invocation_id: "inv-1".into(),
            debug_id: "debug".into(),
            target: InvocationTarget {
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
            state: vec![],
            partial_state: false,
            random_seed: 7,
            idempotency_key: "idempotent".into(),
            protocol: PinnedProtocol::new(ProtocolVersion::V1, BTreeSet::new()),
            code_revision: "rev".into(),
            deployment_id: None,
            now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
        })
    }

    #[test]
    fn invocation_target_round_trips_an_explicit_environment() {
        // Arrange
        let target = InvocationTarget {
            namespace: "billing".into(),
            environment: Some("staging".into()),
            workflow: "invoice".into(),
            version: "2.1.0".into(),
            version_tag: None,
            key: "call-1".into(),
            handler: "run".into(),
        };

        // Act
        let json = serde_json::to_value(&target).expect("serialize invocation target");
        let decoded: InvocationTarget =
            serde_json::from_value(json.clone()).expect("deserialize invocation target");

        // Assert
        assert_eq!(decoded, target);
        assert_eq!(json["environment"], "staging");
    }

    #[test]
    fn codec_accepts_arbitrary_fragmentation() {
        // Arrange
        let codec = FrameCodec::default();
        let encoded = codec.encode(&start()).unwrap();
        let mut decoder = FrameDecoder::new(codec);
        let mut decoded = Vec::new();

        // Act
        for byte in encoded {
            decoded.extend(decoder.push(&[byte]).unwrap());
        }

        // Assert
        assert_eq!(decoded, vec![start()]);
    }

    #[test]
    fn codec_rejects_unknown_and_truncated_frames() {
        // Arrange
        let codec = FrameCodec::default();

        // Act
        let unknown = codec.decode(b"FLK1\0\x01\0\x7f\0\0\0\0");
        let truncated = codec.decode(b"FLK1");

        // Assert
        assert_eq!(unknown, Err(CodecError::UnknownFrameKind(127)));
        assert_eq!(truncated, Err(CodecError::Truncated));
    }

    #[test]
    fn command_fingerprint_is_strict_and_payload_is_redacted() {
        // Arrange
        let command = Command::Run {
            name: "side-effect".into(),
            completion_id: 1,
            effect_id: "effect".into(),
        };

        // Act
        let fingerprint = command.fingerprint();

        // Assert
        assert_eq!(fingerprint.name, "Run");
        assert!(ServiceProtocol::redact_payload_fingerprint(&fingerprint).starts_with("sha256:"));
    }

    #[test]
    fn future_limits_are_checked_before_progress() {
        // Arrange
        let future = DurableFuture::All {
            children: vec![DurableFuture::Signal {
                name: "wake".into(),
            }],
        };

        // Act
        let valid = future.validate(0, &ServiceLimits::default());
        let too_deep = future.validate(65, &ServiceLimits::default());

        // Assert
        assert!(valid.is_ok());
        assert!(too_deep.is_err());
    }

    #[test]
    fn bounded_malformed_inputs_never_panic() {
        // Arrange
        let codec = FrameCodec::default();

        // Act
        for seed in 0u32..256 {
            let mut state = seed.wrapping_add(1);
            let mut bytes = [0u8; 64];
            for byte in &mut bytes {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                *byte = (state >> 24) as u8;
            }
            let result = PanicCatchUnwind(|| codec.decode(&bytes));

            // Assert
            assert!(result.is_ok(), "decoder panicked for seed {seed}");
        }
    }

    #[test]
    fn frame_and_future_bounds_are_enforced() {
        // Arrange
        let limits = ServiceLimits {
            max_frame_bytes: FRAME_HEADER_BYTES + 8,
            max_payload_bytes: 8,
            max_journal_entries: 1,
            max_future_depth: 1,
            max_future_fanout: 1,
        };
        let codec = FrameCodec::new(limits.clone());
        let nested = DurableFuture::All {
            children: vec![DurableFuture::All {
                children: vec![DurableFuture::Signal { name: "x".into() }],
            }],
        };

        // Act
        let encoded = codec.encode(&start());
        let validation = nested.validate(0, &limits);

        // Assert
        assert_eq!(encoded, Err(CodecError::FrameTooLarge));
        assert!(matches!(validation, Err(LimitError::FutureDepth { .. })));
    }

    #[test]
    fn protocol_kinds_commands_versions_and_capabilities_are_exhaustive() {
        // Arrange
        let target = InvocationTarget {
            namespace: "default".into(),
            environment: None,
            workflow: "demo".into(),
            version: "1.0.0".into(),
            version_tag: None,
            key: "key".into(),
            handler: "run".into(),
        };
        let commands = vec![
            Command::Input {
                payload: vec![1],
                content_type: "application/octet-stream".into(),
            },
            Command::Run {
                name: "run".into(),
                completion_id: 1,
                effect_id: "effect".into(),
            },
            Command::Sleep {
                duration_ms: 1,
                completion_id: 2,
                name: Some("sleep".into()),
            },
            Command::Call {
                target: target.clone(),
                payload: vec![2],
                content_type: "application/json".into(),
                completion_id: 3,
            },
            Command::Send {
                target: target.clone(),
                payload: vec![3],
                content_type: "application/json".into(),
                idempotency_key: "idempotency".into(),
            },
            Command::GetState {
                key: b"key".to_vec(),
                completion_id: 4,
            },
            Command::SetState {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
                content_type: "text/plain".into(),
            },
            Command::ClearState {
                key: b"key".to_vec(),
            },
            Command::GetPromise {
                name: "promise".into(),
                completion_id: 5,
            },
            Command::CreateAwakeable {
                name: "awakeable".into(),
                ttl_ms: Some(60_000),
                completion_id: 6,
            },
            Command::CompletePromise {
                name: "promise".into(),
                value: ValueOrFailure::Void,
            },
            Command::Attach {
                execution: ExecutionRef::new("workflow-run", "run-0").expect("execution ref"),
                completion_id: 6,
            },
            Command::GetOutput {
                execution: ExecutionRef::new("workflow-run", "run-0").expect("execution ref"),
                completion_id: 7,
            },
            Command::Output {
                value: ValueOrFailure::Value {
                    bytes: vec![1],
                    content_type: "application/octet-stream".into(),
                },
            },
            Command::End,
            Command::Cancel {
                reason: "cancelled".into(),
            },
        ];
        let frames = [
            start(),
            ServiceFrame::Command(CommandMessage {
                index: 0,
                command: Command::End,
                fingerprint: Command::End.fingerprint(),
            }),
            ServiceFrame::Notification(NotificationMessage {
                completion_id: 1,
                result: ValueOrFailure::Void,
            }),
            ServiceFrame::Ack(AckMessage {
                command_index: 0,
                committed: true,
                completion: None,
            }),
            ServiceFrame::Suspend(SuspendMessage {
                future: DurableFuture::Signal {
                    name: "wake".into(),
                },
            }),
            ServiceFrame::End(EndMessage {
                output: ValueOrFailure::Failure(Failure {
                    code: "FAILED".into(),
                    message: "failed".into(),
                    retryable: true,
                }),
            }),
            ServiceFrame::Negotiate(NegotiateMessage {
                client_range: VersionRange::v1(),
                capabilities: BTreeSet::from([ProtocolCapability::Streaming]),
                handshake: true,
            }),
        ];

        // Act
        let ids = commands.iter().map(Command::id).collect::<BTreeSet<_>>();
        let names = commands.iter().map(Command::name).collect::<BTreeSet<_>>();
        let kinds = frames
            .iter()
            .map(ServiceFrame::kind)
            .collect::<BTreeSet<_>>();
        let negotiated = ServiceProtocol::negotiate_capabilities(
            VersionRange::v1(),
            VersionRange::v1(),
            &BTreeSet::from([ProtocolCapability::Streaming]),
            &BTreeSet::from([
                ProtocolCapability::Streaming,
                ProtocolCapability::BatchInvoke,
            ]),
        )
        .expect("negotiation");

        // Assert
        assert_eq!(ids.len(), 16);
        assert_eq!(names.len(), 16);
        assert_eq!(kinds.len(), 7);
        assert_eq!(ServiceProtocol::protocol_version(), ProtocolVersion::V1);
        assert_eq!(negotiated.version, ProtocolVersion::V1);
        assert_eq!(
            negotiated.capabilities,
            BTreeSet::from([ProtocolCapability::Streaming])
        );
    }

    #[test]
    fn durable_future_variants_enforce_quorum_and_fanout_limits() {
        // Arrange
        let leaves = vec![
            DurableFuture::Completion { id: 1 },
            DurableFuture::Signal {
                name: "signal".into(),
            },
        ];
        let valid_futures = [
            DurableFuture::All {
                children: leaves.clone(),
            },
            DurableFuture::FirstCompleted {
                children: leaves.clone(),
            },
            DurableFuture::FirstSucceeded {
                children: leaves.clone(),
            },
            DurableFuture::Quorum {
                required: 1,
                children: leaves.clone(),
            },
        ];
        let limits = ServiceLimits {
            max_future_fanout: 1,
            ..ServiceLimits::default()
        };
        let invalid_zero = DurableFuture::Quorum {
            required: 0,
            children: leaves.clone(),
        };
        let invalid_required = DurableFuture::Quorum {
            required: 3,
            children: leaves,
        };
        let too_many_children = DurableFuture::All {
            children: vec![DurableFuture::Signal { name: "a".into() }; 2],
        };

        // Act
        let valid_results = valid_futures
            .iter()
            .map(|future| future.validate(0, &ServiceLimits::default()))
            .collect::<Vec<_>>();
        let zero_result = invalid_zero.validate(0, &ServiceLimits::default());
        let required_result = invalid_required.validate(0, &ServiceLimits::default());
        let fanout_result = too_many_children.validate(0, &limits);

        // Assert
        assert!(valid_results.iter().all(Result::is_ok));
        assert_eq!(zero_result, Err(LimitError::InvalidQuorum));
        assert_eq!(required_result, Err(LimitError::InvalidQuorum));
        assert_eq!(fanout_result, Err(LimitError::FutureFanout { max: 1 }));
    }

    #[test]
    fn codec_rejects_each_malformed_header_payload_and_length() {
        // Arrange
        let codec = FrameCodec::default();
        let valid_end = codec
            .encode(&ServiceFrame::End(EndMessage {
                output: ValueOrFailure::Void,
            }))
            .unwrap();
        let mut wrong_kind = valid_end.clone();
        wrong_kind[6..8].copy_from_slice(&(FrameKind::Start as u16).to_be_bytes());
        let too_large_codec = FrameCodec::new(ServiceLimits {
            max_frame_bytes: FRAME_HEADER_BYTES,
            ..ServiceLimits::default()
        });

        // Act
        let invalid_magic = codec.decode(
            &raw_frame(1, 1, &[], None)
                .iter()
                .enumerate()
                .map(|(index, byte)| if index == 3 { *byte ^ 1 } else { *byte })
                .collect::<Vec<_>>(),
        );
        let unsupported_schema = codec.decode(&raw_frame(2, 1, &[], None));
        let truncated_payload = codec.decode(&raw_frame(1, 1, &[], Some(3)));
        let extra_bytes = codec.decode(&[valid_end.as_slice(), &[0]].concat());
        let invalid_payload = codec.decode(&raw_frame(1, 2, b"not-json", None));
        let mismatched_kind = codec.decode(&wrong_kind);
        let too_large = too_large_codec.decode(&raw_frame(1, 6, b"x", None));

        // Assert
        assert_eq!(invalid_magic, Err(CodecError::InvalidMagic));
        assert_eq!(unsupported_schema, Err(CodecError::UnsupportedSchema(2)));
        assert_eq!(truncated_payload, Err(CodecError::Truncated));
        assert_eq!(extra_bytes, Err(CodecError::InvalidLength));
        assert!(matches!(
            invalid_payload,
            Err(CodecError::InvalidPayload(_))
        ));
        assert_eq!(
            mismatched_kind,
            Err(CodecError::InvalidPayload(
                "frame kind does not match payload".into()
            ))
        );
        assert_eq!(too_large, Err(CodecError::FrameTooLarge));
    }

    #[test]
    fn frame_decoder_emits_multiple_frames_and_clears_oversized_buffers() {
        // Arrange
        let codec = FrameCodec::default();
        let first = codec
            .encode(&ServiceFrame::End(EndMessage {
                output: ValueOrFailure::Void,
            }))
            .unwrap();
        let second = codec
            .encode(&ServiceFrame::Notification(NotificationMessage {
                completion_id: 1,
                result: ValueOrFailure::Void,
            }))
            .unwrap();
        let mut decoder = FrameDecoder::new(codec);
        let oversized_codec = FrameCodec::new(ServiceLimits {
            max_frame_bytes: FRAME_HEADER_BYTES,
            ..ServiceLimits::default()
        });
        let mut oversized_decoder = FrameDecoder::new(oversized_codec);

        // Act
        let frames = decoder.push(&[first, second].concat()).unwrap();
        let oversized_result = oversized_decoder.push(&raw_frame(1, 6, b"x", None));

        // Assert
        assert_eq!(frames.len(), 2);
        assert!(matches!(frames[0], ServiceFrame::End(_)));
        assert!(matches!(frames[1], ServiceFrame::Notification(_)));
        assert_eq!(oversized_result, Err(CodecError::FrameTooLarge));
        assert_eq!(oversized_decoder.buffered_bytes(), 0);
    }
}
