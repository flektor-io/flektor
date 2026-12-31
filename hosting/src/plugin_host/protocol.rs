use flektor_plugin_sdk::DescriptorDigest;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const MAX_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;
/// Handshake feature of a sidecar that also serves its own capability provider.
#[cfg(feature = "protocol")]
pub(crate) const CAPABILITY_PROVIDER_FEATURE: &str = "capability-provider";
pub const SIDECAR_ENVELOPE_MARGIN: usize = 64 * 1024;
pub const MAX_GRPC_MESSAGE_BYTES: usize = MAX_PAYLOAD_BYTES + SIDECAR_ENVELOPE_MARGIN;
pub const TCP_TRANSPORT_V1: &str = "tcp.v1";
pub const UNIX_TRANSPORT_V1: &str = "unix.v1";

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("plugin payload is {actual} bytes; maximum is {maximum}")]
    PayloadTooLarge { actual: usize, maximum: usize },
    #[error("plugin protocol mismatch: expected {expected}, got {actual}")]
    ProtocolMismatch { expected: String, actual: String },
    #[error("plugin response is empty")]
    EmptyResponse,
    #[error("plugin request is missing idempotency_key")]
    MissingIdempotencyKey,
    #[error("plugin response has no terminal event")]
    MissingTerminalEvent,
    #[error("plugin response emitted more than one terminal event")]
    MultipleTerminalEvents,
    #[error("plugin response emitted {actual} events; maximum is {maximum}")]
    TooManyEvents { actual: usize, maximum: usize },
    #[error("plugin response buffered {actual} payload bytes; maximum is {maximum}")]
    BufferedPayloadTooLarge { actual: usize, maximum: usize },
    #[error("plugin response payload size overflowed")]
    BufferedPayloadSizeOverflow,
    #[error("plugin response emitted data after its terminal event")]
    DataAfterTerminal,
    #[error("plugin descriptor digest mismatch: expected {expected}, got {actual}")]
    DescriptorDigestMismatch { expected: String, actual: String },
    #[error("plugin descriptor JSON must be an array")]
    InvalidDescriptorJson,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandshakeRequest {
    pub protocol: String,
    pub host_version: String,
    #[serde(default)]
    pub package_id: String,
    #[serde(default)]
    pub package_version: String,
    #[serde(default)]
    pub nonce: String,
    #[serde(default)]
    pub required_features: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandshakeResponse {
    pub plugin_id: String,
    pub protocol: String,
    pub version: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub nonce: String,
    #[serde(default)]
    pub execution_mode: String,
    /// Versioned transports supported by the sidecar; omitted by legacy TCP-only peers.
    #[serde(default)]
    pub supported_transports: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DescribeRequest {
    pub package_id: String,
    pub package_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DescribeResponse {
    pub package_id: String,
    pub package_version: String,

    pub operator_descriptors_json: Vec<u8>,
    pub descriptors_sha256: String,
}

impl DescribeResponse {
    pub fn validate_payload(&self, maximum: usize) -> Result<(), ProtocolError> {
        let maximum = maximum.min(MAX_PAYLOAD_BYTES);
        if self.operator_descriptors_json.len() > maximum {
            return Err(ProtocolError::PayloadTooLarge {
                actual: self.operator_descriptors_json.len(),
                maximum,
            });
        }
        Ok(())
    }

    pub fn verify_digest(&self) -> Result<(), ProtocolError> {
        let descriptors: Vec<serde_json::Value> =
            serde_json::from_slice(&self.operator_descriptors_json)
                .map_err(|_| ProtocolError::InvalidDescriptorJson)?;
        let actual = DescriptorDigest::from_descriptors(&descriptors)
            .map_err(|_| ProtocolError::InvalidDescriptorJson)?;
        let actual = actual.as_str();
        if !self.descriptors_sha256.eq_ignore_ascii_case(actual) {
            return Err(ProtocolError::DescriptorDigestMismatch {
                expected: self.descriptors_sha256.clone(),
                actual: actual.to_owned(),
            });
        }
        Ok(())
    }

    pub fn verify_signed_digest(&self, expected: &str) -> Result<(), ProtocolError> {
        self.verify_digest()?;
        if !self.descriptors_sha256.eq_ignore_ascii_case(expected) {
            return Err(ProtocolError::DescriptorDigestMismatch {
                expected: expected.to_owned(),
                actual: self.descriptors_sha256.clone(),
            });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecuteNodeRequest {
    pub execution_id: String,
    pub invocation_id: String,
    #[serde(default)]
    pub invocation_token: String,
    pub node_id: String,
    pub extension_id: String,
    #[serde(default)]
    pub extension_version: String,
    #[serde(default)]
    pub attempt: i32,
    #[serde(default)]
    pub deadline_ms: u64,

    #[serde(default)]
    pub idempotency_key: String,
    #[serde(default)]
    pub hermetic: bool,
    #[serde(default)]
    pub egress_policy_json: Vec<u8>,
    pub resolved_input: Vec<u8>,
    #[serde(default)]
    pub extension_state: Vec<u8>,
    #[serde(default)]
    pub resume_signal: ResumeSignal,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub redacted_context: Vec<u8>,
    #[serde(default)]
    pub secret_handles: Vec<String>,
    #[serde(default)]
    pub operator_kind: String,
    #[serde(default = "default_schema_version")]
    pub schema_version: i32,
    #[serde(default)]
    pub traceparent: String,
    #[serde(default)]
    pub tracestate: String,
    #[serde(default)]
    pub baggage: String,
}

const fn default_schema_version() -> i32 {
    1
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResumeSignal {
    #[serde(default)]
    pub topic: String,
    #[serde(default)]
    pub correlation_digest: String,
    #[serde(default)]
    pub payload: Vec<u8>,
}

impl ExecuteNodeRequest {
    pub fn payload_size(&self) -> usize {
        self.resolved_input
            .len()
            .saturating_add(self.extension_state.len())
            .saturating_add(self.resume_signal.payload.len())
            .saturating_add(self.redacted_context.len())
            .saturating_add(self.egress_policy_json.len())
    }

    pub fn validate_payload(&self, maximum: usize) -> Result<(), ProtocolError> {
        if self.idempotency_key.trim().is_empty() {
            return Err(ProtocolError::MissingIdempotencyKey);
        }
        let maximum = maximum.min(MAX_PAYLOAD_BYTES);
        let actual = self.payload_size();
        if actual > maximum {
            return Err(ProtocolError::PayloadTooLarge { actual, maximum });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecuteNodeResponse {
    #[serde(default)]
    pub complete: Option<Vec<u8>>,
    #[serde(default)]
    pub suspend: Option<Vec<u8>>,
    #[serde(default)]
    pub fail: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecuteEvent {
    #[serde(default)]
    pub progress: Option<Vec<u8>>,
    #[serde(default)]
    pub complete: Option<Vec<u8>>,
    #[serde(default)]
    pub suspend: Option<Vec<u8>>,
    #[serde(default)]
    pub fail: Option<Vec<u8>>,
}

impl ExecuteEvent {
    pub fn is_terminal(&self) -> bool {
        self.complete.is_some() || self.suspend.is_some() || self.fail.is_some()
    }

    pub fn validate_payload(&self, maximum: usize) -> Result<(), ProtocolError> {
        let maximum = maximum.min(MAX_PAYLOAD_BYTES);
        let values = [&self.progress, &self.complete, &self.suspend, &self.fail];
        let populated = values.iter().filter(|value| value.is_some()).count();
        if populated != 1 {
            return Err(ProtocolError::EmptyResponse);
        }
        let actual = values.into_iter().flatten().next().map_or(0, Vec::len);
        if actual > maximum {
            return Err(ProtocolError::PayloadTooLarge { actual, maximum });
        }
        Ok(())
    }

    pub(crate) fn payload_len(&self) -> usize {
        [&self.progress, &self.complete, &self.suspend, &self.fail]
            .into_iter()
            .flatten()
            .next()
            .map_or(0, Vec::len)
    }

    pub(crate) fn validate_stream(
        events: &[Self],
        maximum_events: usize,
        maximum_bytes: usize,
        maximum_event_bytes: usize,
    ) -> Result<(), ProtocolError> {
        let maximum_events = maximum_events.min(MAX_EXECUTE_EVENTS);
        let maximum_bytes = maximum_bytes.min(MAX_EXECUTE_BUFFER_BYTES);
        let mut buffered_bytes = 0usize;
        let mut terminal_count = 0usize;
        for (index, event) in events.iter().enumerate() {
            let count = index.checked_add(1).ok_or(ProtocolError::TooManyEvents {
                actual: usize::MAX,
                maximum: maximum_events,
            })?;
            if count > maximum_events {
                return Err(ProtocolError::TooManyEvents {
                    actual: count,
                    maximum: maximum_events,
                });
            }
            event.validate_payload(maximum_event_bytes)?;
            buffered_bytes = buffered_bytes
                .checked_add(event.payload_len())
                .ok_or(ProtocolError::BufferedPayloadSizeOverflow)?;
            if buffered_bytes > maximum_bytes {
                return Err(ProtocolError::BufferedPayloadTooLarge {
                    actual: buffered_bytes,
                    maximum: maximum_bytes,
                });
            }
            if event.is_terminal() {
                terminal_count = terminal_count
                    .checked_add(1)
                    .ok_or(ProtocolError::MultipleTerminalEvents)?;
                if terminal_count > 1 {
                    return Err(ProtocolError::MultipleTerminalEvents);
                }
            } else if terminal_count == 1 {
                return Err(ProtocolError::DataAfterTerminal);
            }
        }
        Ok(())
    }

    pub fn terminal_response(
        events: &[Self],
        maximum: usize,
    ) -> Result<ExecuteNodeResponse, ProtocolError> {
        let terminals = events
            .iter()
            .filter(|event| event.is_terminal())
            .collect::<Vec<_>>();
        let [terminal] = terminals.as_slice() else {
            return Err(if terminals.is_empty() {
                ProtocolError::MissingTerminalEvent
            } else {
                ProtocolError::MultipleTerminalEvents
            });
        };
        terminal.validate_payload(maximum)?;
        Ok(ExecuteNodeResponse {
            complete: terminal.complete.clone(),
            suspend: terminal.suspend.clone(),
            fail: terminal.fail.clone(),
        })
    }
}

pub(crate) const MAX_EXECUTE_EVENTS: usize = 1024;
pub(crate) const MAX_EXECUTE_BUFFER_BYTES: usize = 16 * 1024 * 1024;

impl ExecuteNodeResponse {
    pub fn validate_payload(&self, maximum: usize) -> Result<(), ProtocolError> {
        let populated = [
            self.complete.as_ref(),
            self.suspend.as_ref(),
            self.fail.as_ref(),
        ]
        .into_iter()
        .flatten()
        .count();
        if populated != 1 {
            return Err(ProtocolError::EmptyResponse);
        }
        let actual = self
            .complete
            .as_ref()
            .or(self.suspend.as_ref())
            .or(self.fail.as_ref())
            .map_or(0, Vec::len);
        let maximum = maximum.min(MAX_PAYLOAD_BYTES);
        if actual > maximum {
            return Err(ProtocolError::PayloadTooLarge { actual, maximum });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct HealthCheckRequest {
    #[serde(default)]
    pub plugin_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthCheckResponse {
    pub ready: bool,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolveSecretRequest {
    pub handle: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolveSecretResponse {
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShutdownRequest {
    #[serde(default)]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShutdownResponse {
    pub accepted: bool,
    #[serde(default)]
    pub message: String,
}

#[cfg(test)]
mod tests {
    use crate::plugin_host::protocol::{
        DescribeResponse, ExecuteEvent, ExecuteNodeRequest, ExecuteNodeResponse,
        MAX_GRPC_MESSAGE_BYTES, MAX_PAYLOAD_BYTES, ProtocolError, ResumeSignal,
        SIDECAR_ENVELOPE_MARGIN,
    };
    use flektor_plugin_sdk::DescriptorDigest;

    #[test]
    fn describe_digest_matches_canonical_content_and_signed_manifest() {
        // Arrange
        let descriptors = br#"[{"schemaVersion":1,"kind":"example.echo"}]"#.to_vec();
        let expected = DescriptorDigest::from_descriptors(&[
            serde_json::json!({"kind": "example.echo", "schemaVersion": 1}),
        ])
        .unwrap();
        let response = DescribeResponse {
            package_id: "example.echo".into(),
            package_version: "1.0.0".into(),
            operator_descriptors_json: descriptors,
            descriptors_sha256: expected.as_str().into(),
        };

        // Act
        let valid = response.verify_signed_digest(expected.as_str());
        let mismatched = response.verify_signed_digest("sha256:wrong");

        // Assert
        assert!(valid.is_ok());
        assert!(matches!(
            mismatched,
            Err(ProtocolError::DescriptorDigestMismatch { .. })
        ));
    }

    #[test]
    fn describe_without_a_digest_is_rejected() {
        // Arrange
        let response = DescribeResponse {
            package_id: "example.echo".into(),
            package_version: "1.0.0".into(),
            operator_descriptors_json: br#"[{"kind":"example.echo","schemaVersion":1}]"#.to_vec(),
            descriptors_sha256: String::new(),
        };

        // Act
        let result = response.verify_digest();

        // Assert
        assert!(matches!(
            result,
            Err(ProtocolError::DescriptorDigestMismatch { expected, .. }) if expected.is_empty()
        ));
    }

    #[test]
    fn request_payload_is_bounded_before_transport() {
        // Arrange
        let request = ExecuteNodeRequest {
            execution_id: "exec".into(),
            invocation_id: "inv".into(),
            invocation_token: String::new(),
            node_id: "work".into(),
            extension_id: "acme.work".into(),
            extension_version: "1.0.0".into(),
            attempt: 1,
            deadline_ms: 1_000,
            idempotency_key: "exec/inv".into(),
            hermetic: false,
            egress_policy_json: Vec::new(),
            resolved_input: vec![0; MAX_PAYLOAD_BYTES],
            extension_state: vec![1],
            resume_signal: ResumeSignal::default(),
            capabilities: Vec::new(),
            redacted_context: Vec::new(),
            secret_handles: Vec::new(),
            operator_kind: "FLEKTOR.TEST:RUN".into(),
            schema_version: 1,
            traceparent: String::new(),
            tracestate: String::new(),
            baggage: String::new(),
        };

        // Act
        let result = request.validate_payload(MAX_PAYLOAD_BYTES);

        // Assert
        assert!(matches!(result, Err(ProtocolError::PayloadTooLarge { .. })));
    }

    #[test]
    fn payload_limit_accepts_exact_maximum_and_rejects_one_byte_more() {
        // Arrange
        let exact = ExecuteNodeRequest {
            execution_id: "exec".into(),
            invocation_id: "inv".into(),
            invocation_token: String::new(),
            node_id: "work".into(),
            extension_id: "acme.work".into(),
            extension_version: "1.0.0".into(),
            attempt: 1,
            deadline_ms: 1_000,
            idempotency_key: "exec/inv".into(),
            hermetic: false,
            egress_policy_json: Vec::new(),
            resolved_input: vec![0; MAX_PAYLOAD_BYTES],
            extension_state: Vec::new(),
            resume_signal: ResumeSignal::default(),
            capabilities: Vec::new(),
            redacted_context: Vec::new(),
            secret_handles: Vec::new(),
            operator_kind: "FLEKTOR.TEST:RUN".into(),
            schema_version: 1,
            traceparent: String::new(),
            tracestate: String::new(),
            baggage: String::new(),
        };
        let oversized = ExecuteNodeRequest {
            resolved_input: vec![0; MAX_PAYLOAD_BYTES + 1],
            ..exact.clone()
        };

        // Act
        let exact_result = exact.validate_payload(MAX_PAYLOAD_BYTES);
        let oversized_result = oversized.validate_payload(MAX_PAYLOAD_BYTES);

        // Assert
        assert!(exact_result.is_ok());
        assert!(matches!(
            oversized_result,
            Err(ProtocolError::PayloadTooLarge {
                actual,
                maximum: MAX_PAYLOAD_BYTES
            }) if actual == MAX_PAYLOAD_BYTES + 1
        ));
        assert_eq!(
            MAX_GRPC_MESSAGE_BYTES,
            MAX_PAYLOAD_BYTES + SIDECAR_ENVELOPE_MARGIN
        );
    }

    #[test]
    fn response_requires_exactly_one_outcome() {
        // Arrange
        let response = ExecuteNodeResponse::default();

        // Act
        let result = response.validate_payload(MAX_PAYLOAD_BYTES);

        // Assert
        assert!(matches!(result, Err(ProtocolError::EmptyResponse)));
    }

    #[test]
    fn streamed_execution_keeps_progress_but_requires_one_terminal_outcome() {
        // Arrange
        let events = vec![
            ExecuteEvent {
                progress: Some(br#"{"phase":"halfway"}"#.to_vec()),
                ..ExecuteEvent::default()
            },
            ExecuteEvent {
                complete: Some(br#"{"ok":true}"#.to_vec()),
                ..ExecuteEvent::default()
            },
        ];

        // Act
        let terminal = ExecuteEvent::terminal_response(&events, MAX_PAYLOAD_BYTES)
            .expect("one terminal event");

        // Assert
        assert_eq!(terminal.complete, Some(br#"{"ok":true}"#.to_vec()));
    }

    #[test]
    fn stream_limits_accept_exact_boundaries_and_reject_the_next_event_or_byte() {
        // Arrange
        let event = ExecuteEvent {
            progress: Some(vec![1, 2]),
            ..ExecuteEvent::default()
        };
        let exact_events = vec![event.clone(), event.clone()];
        let too_many_events = vec![event.clone(), event.clone(), event.clone()];
        let too_many_bytes = vec![
            event,
            ExecuteEvent {
                complete: Some(vec![3]),
                ..ExecuteEvent::default()
            },
        ];

        // Act
        let exact = ExecuteEvent::validate_stream(&exact_events, 2, 4, MAX_PAYLOAD_BYTES);
        let count_overflow =
            ExecuteEvent::validate_stream(&too_many_events, 2, 6, MAX_PAYLOAD_BYTES);
        let byte_overflow = ExecuteEvent::validate_stream(&too_many_bytes, 2, 2, MAX_PAYLOAD_BYTES);

        // Assert
        assert!(exact.is_ok());
        assert!(matches!(
            count_overflow,
            Err(ProtocolError::TooManyEvents {
                actual: 3,
                maximum: 2
            })
        ));
        assert!(matches!(
            byte_overflow,
            Err(ProtocolError::BufferedPayloadTooLarge {
                actual: 3,
                maximum: 2
            })
        ));
    }

    #[test]
    fn stream_rejects_multiple_terminals_and_data_after_terminal() {
        // Arrange
        let terminals = vec![
            ExecuteEvent {
                complete: Some(vec![1]),
                ..ExecuteEvent::default()
            },
            ExecuteEvent {
                fail: Some(vec![2]),
                ..ExecuteEvent::default()
            },
        ];
        let trailing_progress = vec![
            ExecuteEvent {
                complete: Some(vec![1]),
                ..ExecuteEvent::default()
            },
            ExecuteEvent {
                progress: Some(vec![2]),
                ..ExecuteEvent::default()
            },
        ];

        // Act
        let multiple = ExecuteEvent::validate_stream(&terminals, 4, 4, MAX_PAYLOAD_BYTES);
        let trailing = ExecuteEvent::validate_stream(&trailing_progress, 4, 4, MAX_PAYLOAD_BYTES);

        // Assert
        assert!(matches!(
            multiple,
            Err(ProtocolError::MultipleTerminalEvents)
        ));
        assert!(matches!(trailing, Err(ProtocolError::DataAfterTerminal)));
    }
}
