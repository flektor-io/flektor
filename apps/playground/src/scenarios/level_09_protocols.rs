use std::collections::BTreeSet;

use flektor_contracts::domain::error::{CoreError, ErrorPhase, FlektorError};
use flektor_contracts::domain::runtime::VersionRange;
use flektor_contracts::domain::runtime::{NegotiatedProtocol, ProtocolCapability, ProtocolVersion};
use flektor_host::protocol_impl::{EngineStreamChunk, EngineStreamCommand, EngineStreamEvent};
use flektor_runtime::composition::internal::{
    CodecError, EndMessage, FrameCodec, FrameDecoder, ServiceFrame, ValueOrFailure,
};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream};
use serde_json::{from_value, json};

const ERROR_ENVELOPE_FIXTURE: &str =
    include_str!("../../../../contracts/1.0.0/fixtures/error-envelopes.json");

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, failed_case, simple_scenario, successful_case};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        simple_scenario(
            "scn-0901-engine-negotiate",
            ScenarioLevel::Protocols,
            "Engine negotiation",
            "Negotiate protocol version and the intersection of capabilities in memory.",
            vec![
                case("success", ExpectedOutcome::Succeeded, negotiate),
                case(
                    "unknown-version",
                    ExpectedOutcome::Failed("invalid_protocol_version"),
                    unknown_version,
                ),
            ],
        ),
        simple_scenario(
            "scn-0902-stream-flow-control",
            ScenarioLevel::Protocols,
            "Stream flow control",
            "Consume a duplex command stream and turn credits into ordered events without a network.",
            vec![case("success", ExpectedOutcome::Succeeded, flow_control)],
        ),
        simple_scenario(
            "scn-0903-envelope-codec",
            ScenarioLevel::Protocols,
            "Envelope codec",
            "Encode and decode a service envelope through arbitrary fragmentation and reject invalid framing.",
            vec![case(
                "fragmented-and-invalid",
                ExpectedOutcome::Succeeded,
                envelope_codec,
            )],
        ),
        simple_scenario(
            "scn-0904-typed-error-envelope",
            ScenarioLevel::Protocols,
            "Typed error envelope",
            "Project a core failure into a stable error envelope with phase, classification, and details.",
            vec![case("projection", ExpectedOutcome::Succeeded, typed_error)],
        ),
    ]
}

fn negotiate() -> Future {
    async move {
        let client = BTreeSet::from([
            ProtocolCapability::Streaming,
            ProtocolCapability::DuplexStreamV1,
        ]);
        let server = BTreeSet::from([
            ProtocolCapability::Streaming,
            ProtocolCapability::StructuredErrors,
        ]);
        let result =
            NegotiatedProtocol::negotiate(VersionRange::v1(), VersionRange::v1(), &client, &server)
                .map_err(|error| ScenarioError(error.to_string()))?;
        if result.capabilities != BTreeSet::from([ProtocolCapability::Streaming]) {
            return Err(ScenarioError("capability intersection mismatch".into()));
        }
        Ok(successful_case(
            json!({"version": result.version, "capabilities": result.capabilities}),
        ))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn unknown_version() -> Future {
    async move {
        let error = from_value::<ProtocolVersion>(json!(99))
            .expect_err("unknown protocol versions must be rejected");
        Ok(failed_case("invalid_protocol_version", error.to_string()))
    }
    .boxed()
}

fn flow_control() -> Future {
    async move {
        let commands = stream::iter([
            Ok(EngineStreamCommand::Credit(2)),
            Ok(EngineStreamCommand::Input {
                payload: b"one".to_vec(),
                content_type: "text/plain".into(),
            }),
            Ok(EngineStreamCommand::Input {
                payload: b"two".to_vec(),
                content_type: "text/plain".into(),
            }),
            Ok(EngineStreamCommand::CloseSend),
        ]);
        let commands = commands
            .collect::<Vec<Result<EngineStreamCommand, String>>>()
            .await;
        let credit = commands
            .iter()
            .filter_map(|command| match command.as_ref().ok()? {
                EngineStreamCommand::Credit(amount) => Some(*amount),
                _ => None,
            })
            .sum::<u32>();
        let items = commands
            .iter()
            .filter(|command| matches!(command, Ok(EngineStreamCommand::Input { .. })))
            .count();
        if credit != 2 || items != 2 {
            return Err(ScenarioError("stream credit accounting mismatch".into()));
        }
        let events = [
            EngineStreamEvent::Opened {
                stream_id: "stream-1".into(),
                cursor: 0,
            },
            EngineStreamEvent::Item(EngineStreamChunk {
                stream_id: Some("stream-1".into()),
                sequence: 0,
                payload: b"one".to_vec(),
                final_chunk: false,
                checksum: None,
                error: None,
            }),
            EngineStreamEvent::Item(EngineStreamChunk {
                stream_id: Some("stream-1".into()),
                sequence: 1,
                payload: b"two".to_vec(),
                final_chunk: true,
                checksum: None,
                error: None,
            }),
            EngineStreamEvent::Completed { cursor: 2 },
        ];
        Ok(successful_case(
            json!({"credit": credit, "items": items, "events": events.len(), "network": false}),
        ))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn envelope_codec() -> Future {
    async move {
        let frame = ServiceFrame::End(EndMessage {
            output: ValueOrFailure::Void,
        });
        let codec = FrameCodec::default();
        let encoded = codec
            .encode(&frame)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let mut decoder = FrameDecoder::new(codec.clone());
        let mut decoded = Vec::new();
        for chunk in encoded.chunks(2) {
            decoded.extend(
                decoder
                    .push(chunk)
                    .map_err(|error| ScenarioError(error.to_string()))?,
            );
        }
        let mut invalid = encoded.clone();
        invalid[0] = b'X';
        let invalid_error = codec
            .decode(&invalid)
            .expect_err("invalid magic must be rejected");
        if decoded != vec![frame] || !matches!(invalid_error, CodecError::InvalidMagic) {
            return Err(ScenarioError("envelope codec contract mismatch".into()));
        }
        Ok(successful_case(json!({
            "decodedFrames": decoded.len(),
            "fragmented": true,
            "invalidFrame": "rejected"
        })))
    }
    .boxed()
}

fn typed_error() -> Future {
    async move {
        // Arrange
        let core_error = CoreError::IdempotencyConflict {
            execution_id: "exec-1".into(),
            existing: "request-a".into(),
            received: "request-b".into(),
        };
        let envelope = FlektorError::from_core(&core_error, ErrorPhase::Persistence);
        let encoded =
            serde_json::to_value(&envelope).map_err(|error| ScenarioError(error.to_string()))?;
        let fixture: serde_json::Value = serde_json::from_str(ERROR_ENVELOPE_FIXTURE)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let fixture_cases = fixture["cases"]
            .as_array()
            .ok_or_else(|| ScenarioError("error fixture cases are missing".into()))?;
        let negative_fixture_cases = fixture["negativeCases"]
            .as_array()
            .ok_or_else(|| ScenarioError("negative error fixture cases are missing".into()))?;

        // Act
        let fixture_errors = fixture_cases
            .iter()
            .map(|case| {
                let error: FlektorError = from_value(case["envelope"].clone())
                    .map_err(|error| ScenarioError(error.to_string()))?;
                let safe = serde_json::to_string(&error)
                    .map_err(|error| ScenarioError(error.to_string()))?;
                let expected = &case["expected"];
                let contract_version = error.contract_version.to_string();
                if expected["scope"].as_str() != Some(error.scope.as_str())
                    || error.code_str() != expected["code"].as_str().unwrap_or_default()
                    || expected["category"].as_str() != Some(error.category.as_str())
                    || expected["retryable"].as_bool() != Some(error.retryable)
                    || expected["terminal"].as_bool() != Some(error.terminal)
                    || expected["pausable"].as_bool() != Some(error.pausable)
                    || expected["contractVersion"].as_str() != Some(contract_version.as_str())
                    || error.phase.as_str() != expected["phase"].as_str().unwrap_or_default()
                    || error.node.as_deref() != expected["node"].as_str()
                    || error.correlation_id.as_deref() != expected["correlationId"].as_str()
                    || safe.contains("fixture-message-secret")
                    || safe.contains("fixture-detail-secret")
                {
                    return Err(ScenarioError(format!(
                        "typed error fixture case {} projection mismatch",
                        case["id"]
                    )));
                }
                Ok(error)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let rejected_negative_cases = negative_fixture_cases
            .iter()
            .filter(|case| {
                case["rustDeserialization"].as_str() == Some("reject")
                    && from_value::<FlektorError>(case["envelope"].clone()).is_err()
            })
            .count();
        let projected_details = &encoded["details"];
        let known_error = fixture_errors
            .iter()
            .find(|error| error.code_str() == "NODE_TIMEOUT");
        let unknown_error = fixture_errors
            .iter()
            .find(|error| error.code_str() == "FUTURE_PROVIDER_FAILURE");

        // Assert
        if envelope.code.to_string() != "IDEMPOTENCY_CONFLICT"
            || envelope.phase != ErrorPhase::Persistence
            || !envelope.terminal
            || projected_details["executionId"] != "exec-1"
            || projected_details["existing"] != "request-a"
            || projected_details["received"] != "request-b"
            || fixture_errors.len() != fixture_cases.len()
            || rejected_negative_cases != negative_fixture_cases.len()
            || known_error.is_none_or(|error| {
                error.scope != "engine"
                    || error.code_str() != "NODE_TIMEOUT"
                    || !error.retryable
                    || !error
                        .origin
                        .as_ref()
                        .is_some_and(|origin| origin.namespace == "connector.sql")
            })
            || unknown_error.is_none_or(|error| {
                error.scope != "engine"
                    || error.code_str() != "FUTURE_PROVIDER_FAILURE"
                    || error.category != "unknown"
                    || error.retryable
            })
        {
            return Err(ScenarioError(
                "typed error fixture projection mismatch".into(),
            ));
        }
        Ok(successful_case(json!({
            "code": envelope.code,
            "phase": envelope.phase,
            "terminal": envelope.terminal,
            "retryable": envelope.retryable,
            "details": envelope.details.len(),
            "contractVersion": envelope.contract_version,
            "negativeFixtureCases": rejected_negative_cases,
            "fixtureErrors": fixture_errors.iter().map(|error| json!({
                "scope": error.scope,
                "code": error.code_str(),
                "category": error.category,
                "retryable": error.retryable,
                "contractVersion": error.contract_version
            })).collect::<Vec<_>>()
        })))
    }
    .boxed()
}
