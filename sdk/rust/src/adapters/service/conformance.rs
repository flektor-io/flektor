use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

use crate::adapters::service::{
    CodecError, Command, CommandFingerprint, CommandMessage, DurableFuture, EndMessage,
    FRAME_HEADER_BYTES, FrameCodec, FrameDecoder, InvocationTarget, LimitError, NegotiateMessage,
    ProtocolCapability, ProtocolVersion, ServiceFrame, ServiceLimits, ServiceProtocol,
    SuspendMessage, ValueOrFailure, VersionRange,
};
use flektor_contracts::domain::context::ExecutionRef;

#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct CorpusManifest {
    pub corpus: String,
    pub schema_version: u16,
    pub fixture: FixtureManifest,
    pub cases: Vec<ConformanceCase>,
}

#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct FixtureManifest {
    pub path: String,
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct ConformanceCase {
    pub id: String,
    pub area: String,
    pub given: Value,
    pub when: Value,
    pub expect: Expected,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "status", rename_all = "PascalCase")]
#[non_exhaustive]
pub enum Expected {
    Pass { value: Option<Value> },
    Fail { code: String },
    Skipped { reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "PascalCase")]
#[non_exhaustive]
pub enum ConformanceStatus {
    Pass,
    Fail { diff: String },
    Skipped { reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct ConformanceResult {
    pub id: String,
    pub status: ConformanceStatus,
}

pub fn run_case(case: &ConformanceCase) -> ConformanceResult {
    let actual = match case.when.get("action").and_then(Value::as_str) {
        Some("negotiate") => run_negotiate(case),
        Some("codec") => run_codec(case),
        Some("replay") => run_replay(case),
        Some("commands") => run_commands(),
        Some("fault") => run_fault(case),
        Some("limits") => run_limits(),
        Some("suspend") => run_suspend(),
        Some("future") => run_future(),
        Some("backpressure") => run_backpressure(),
        Some("wire") => run_wire(case),
        Some("artifact") => run_artifact(case),
        Some("etl") => run_etl(case),
        Some("cdc") => run_cdc(case),
        Some("profile") => run_profile(case),
        Some(action) => Err(format!("unsupported action {action}")),
        None => Err("missing action".into()),
    };
    let status = match (&case.expect, actual) {
        (Expected::Skipped { reason }, _) => ConformanceStatus::Skipped {
            reason: reason.clone(),
        },
        (Expected::Pass { value: expected }, Ok(actual)) => {
            if expected.as_ref().is_none_or(|expected| expected == &actual) {
                ConformanceStatus::Pass
            } else {
                ConformanceStatus::Fail {
                    diff: format!("expected {expected:?}, got {actual:?}"),
                }
            }
        }
        (Expected::Fail { code }, Err(actual)) => {
            if actual.contains(code) {
                ConformanceStatus::Pass
            } else {
                ConformanceStatus::Fail {
                    diff: format!("expected error {code}, got {actual}"),
                }
            }
        }
        (Expected::Pass { .. }, Err(actual)) => ConformanceStatus::Fail { diff: actual },
        (Expected::Fail { code }, Ok(actual)) => ConformanceStatus::Fail {
            diff: format!("expected {code}, got {actual}"),
        },
    };
    ConformanceResult {
        id: case.id.clone(),
        status,
    }
}

fn run_artifact(case: &ConformanceCase) -> Result<Value, String> {
    let value = case.given.get("artifact").ok_or("missing artifact")?;
    for forbidden in ["path", "uri", "credentials", "bytes", "payload"] {
        if value.get(forbidden).is_some() {
            return Err(format!("forbidden field {forbidden}"));
        }
    }
    let schema_version = value
        .get("schemaVersion")
        .and_then(Value::as_u64)
        .ok_or("missing schemaVersion")?;
    if schema_version != 1 {
        return Err("unsupported artifact schema".into());
    }
    let artifact_id = value
        .get("artifactId")
        .and_then(Value::as_str)
        .ok_or("missing artifactId")?;
    if !artifact_id.starts_with("art_") {
        return Err("artifact id must be opaque".into());
    }
    let scope = value.get("scope").ok_or("missing scope")?;
    if scope.get("tenant").and_then(Value::as_str).is_none()
        || scope.get("namespace").and_then(Value::as_str).is_none()
    {
        return Err("artifact scope is required".into());
    }
    if value.get("byteSize").and_then(Value::as_u64).unwrap_or(0) == 0 {
        return Err("artifact byte size must be positive".into());
    }
    let format = value
        .get("format")
        .and_then(Value::as_str)
        .ok_or("missing format")?;
    if !matches!(format, "parquet" | "arrow_ipc") {
        return Err("artifact format must be parquet or arrow_ipc".into());
    }
    if format == "parquet"
        && value.get("contentType").and_then(Value::as_str)
            != Some("application/vnd.apache.parquet")
    {
        return Err("parquet content type is required".into());
    }
    Ok(Value::String("validated".into()))
}

fn run_etl(case: &ConformanceCase) -> Result<Value, String> {
    let request = case.given.get("load").ok_or("missing load")?;
    if request
        .get("batchKey")
        .and_then(Value::as_str)
        .unwrap_or("")
        .is_empty()
    {
        return Err("missing batch key".into());
    }
    if request
        .get("contentMismatch")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Err("BATCH_KEY_CONTENT_MISMATCH".into());
    }
    if request
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|status| status == "committed")
    {
        return Ok(Value::String("already_committed".into()));
    }
    if request
        .get("fencingToken")
        .and_then(Value::as_i64)
        .unwrap_or(-1)
        < 0
    {
        return Err("FENCING_TOKEN_STALE".into());
    }
    Ok(Value::String("staged".into()))
}

fn run_cdc(case: &ConformanceCase) -> Result<Value, String> {
    let consumer = case.given.get("consumer").ok_or("missing consumer")?;
    let current_epoch = consumer
        .get("currentEpoch")
        .and_then(Value::as_i64)
        .ok_or("missing current epoch")?;
    let received_epoch = consumer
        .get("receivedEpoch")
        .and_then(Value::as_i64)
        .ok_or("missing received epoch")?;
    if received_epoch != current_epoch {
        return Err("EPOCH_FENCED".into());
    }
    if consumer
        .get("checkpointBehindRetention")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Err("CHECKPOINT_BEHIND_RETENTION".into());
    }
    Ok(Value::String("checkpointed".into()))
}

pub fn run_manifest(manifest: &CorpusManifest) -> Vec<ConformanceResult> {
    manifest.cases.iter().map(run_case).collect()
}

fn run_negotiate(case: &ConformanceCase) -> Result<Value, String> {
    let client = range(case.given.get("client"))?;
    let server = range(case.given.get("server"))?;
    let capabilities = |value: Option<&Value>| -> BTreeSet<ProtocolCapability> {
        value
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|value| serde_json::from_value(Value::String(value.as_str()?.into())).ok())
            .collect()
    };
    let negotiated = ServiceProtocol::negotiate_capabilities(
        client,
        server,
        &capabilities(case.given.get("clientCapabilities")),
        &capabilities(case.given.get("serverCapabilities")),
    )
    .map_err(|error| error.to_string())?;
    Ok(
        serde_json::json!({"version": negotiated.version.as_u16(), "capabilities": negotiated.capabilities}),
    )
}

fn range(value: Option<&Value>) -> Result<VersionRange, String> {
    let value = value.ok_or("missing range")?;
    let min = ProtocolVersion::from_u16(
        value
            .get("min")
            .and_then(Value::as_u64)
            .ok_or("missing min")? as u16,
    )
    .ok_or("unknown min")?;
    let max = ProtocolVersion::from_u16(
        value
            .get("max")
            .and_then(Value::as_u64)
            .ok_or("missing max")? as u16,
    )
    .ok_or("unknown max")?;
    Ok(VersionRange::new(min, max))
}

fn run_codec(case: &ConformanceCase) -> Result<Value, String> {
    let frame = ServiceFrame::Command(CommandMessage {
        index: 0,
        command: Command::End,
        fingerprint: CommandFingerprint {
            command_id: Command::End.id(),
            name: "End".into(),
            semantic_payload_sha256: [0; 32],
        },
    });
    let codec = FrameCodec::new(ServiceLimits::default());
    let encoded = codec.encode(&frame).map_err(|error| error.to_string())?;
    codec.decode(&encoded).map_err(|error| error.to_string())?;
    Ok(Value::String(
        case.when
            .get("result")
            .and_then(Value::as_str)
            .unwrap_or("roundtrip")
            .into(),
    ))
}

fn run_wire(case: &ConformanceCase) -> Result<Value, String> {
    let position = case.given.get("position").ok_or("missing position")?;
    if position.get("epoch").is_some() {
        return Err("epoch must be carried by ChangeBatch, not ChangePosition".into());
    }
    let offset = position.get("offset").ok_or("missing offset")?;
    if !offset.is_array() {
        return Err("offset must be an array of bytes".into());
    }
    if offset
        .as_array()
        .into_iter()
        .flatten()
        .any(|value| value.as_u64().is_none_or(|value| value > 255))
    {
        return Err("offset contains a value outside byte range".into());
    }
    Ok(Value::String("canonical".into()))
}

fn run_replay(case: &ConformanceCase) -> Result<Value, String> {
    let expected = case
        .given
        .get("expected")
        .and_then(Value::as_str)
        .ok_or("missing expected")?;
    let received = case
        .when
        .get("received")
        .and_then(Value::as_str)
        .ok_or("missing received")?;
    if expected == received {
        Ok(Value::String("matched".into()))
    } else {
        Err("JournalMismatch".into())
    }
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: execution ref."
)]
fn run_commands() -> Result<Value, String> {
    let commands = vec![
        Command::Input {
            payload: vec![],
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
            name: None,
        },
        Command::Call {
            target: InvocationTarget {
                namespace: "n".into(),
                environment: None,
                workflow: "w".into(),
                version: "1".into(),
                version_tag: None,
                key: "k".into(),
                handler: "run".into(),
            },
            payload: vec![],
            content_type: "application/octet-stream".into(),
            completion_id: 3,
        },
        Command::Send {
            target: InvocationTarget {
                namespace: "n".into(),
                environment: None,
                workflow: "w".into(),
                version: "1".into(),
                version_tag: None,
                key: "k".into(),
                handler: "run".into(),
            },
            payload: vec![],
            content_type: "application/octet-stream".into(),
            idempotency_key: "id".into(),
        },
        Command::GetState {
            key: b"k".to_vec(),
            completion_id: 4,
        },
        Command::SetState {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            content_type: "text/plain".into(),
        },
        Command::ClearState { key: b"k".to_vec() },
        Command::GetPromise {
            name: "p".into(),
            completion_id: 5,
        },
        Command::CreateAwakeable {
            name: "awakeable".into(),
            ttl_ms: Some(60_000),
            completion_id: 6,
        },
        Command::CompletePromise {
            name: "p".into(),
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
            value: ValueOrFailure::Void,
        },
        Command::End,
        Command::Cancel {
            reason: "test".into(),
        },
    ];
    let mut ids = BTreeSet::new();
    for command in &commands {
        if !ids.insert(command.id()) {
            return Err("duplicate command id".into());
        }
    }
    Ok(Value::Number((ids.len() as u64).into()))
}

fn run_fault(case: &ConformanceCase) -> Result<Value, String> {
    let point = case
        .when
        .get("point")
        .and_then(Value::as_str)
        .ok_or("missing fault point")?;
    let known = [
        "before_command_append",
        "after_command_append",
        "after_effect",
        "after_completion_append",
        "before_ack",
        "before_suspend",
        "after_wake",
    ];
    if known.contains(&point) {
        Ok(Value::String("FaultPoint".into()))
    } else {
        Err(format!("unknown FaultPoint {point}"))
    }
}

fn run_profile(case: &ConformanceCase) -> Result<Value, String> {
    let binding = case
        .given
        .get("binding")
        .ok_or("missing binding")?
        .as_object()
        .ok_or("binding must be an object")?;

    let version = binding
        .get("version")
        .and_then(Value::as_u64)
        .ok_or("binding.version is required")?;
    if version == 0 {
        return Err("PROFILE_VERSION_UNAVAILABLE: latest_at_admission must be pinned".into());
    }

    let tenant = binding
        .get("tenant")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let context_tenant = case
        .when
        .get("tenant")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if tenant.is_empty() {
        return Err("RUNTIME_PROFILE_SCOPE_DENIED: profile scope has no tenant".into());
    }
    if !context_tenant.is_empty() && tenant != context_tenant {
        return Err("RUNTIME_PROFILE_SCOPE_DENIED: tenant mismatch".into());
    }

    validate_provenance(binding)?;

    let mut targets = BTreeSet::new();
    validate_secrets(binding, &mut targets)?;

    if let Some(requested) = case.when.get("requestedTarget").and_then(Value::as_str)
        && !targets.contains(requested)
    {
        return Err(format!("SECRET_REFERENCE_NOT_FOUND: {requested}"));
    }

    Ok(Value::String("pinned".into()))
}

fn validate_provenance(binding: &serde_json::Map<String, Value>) -> Result<(), String> {
    let empty_chain = Vec::new();
    let chain = binding
        .get("provenance")
        .and_then(Value::as_array)
        .unwrap_or(&empty_chain);
    let levels = ["global", "tenant", "workspace", "workflow", "trigger"];
    let mut seen_profiles = BTreeSet::new();
    let mut previous_level: Option<usize> = None;
    for entry in chain {
        let level = entry
            .get("level")
            .and_then(Value::as_str)
            .ok_or("provenance.level is required")?;
        let rank = levels
            .iter()
            .position(|candidate| *candidate == level)
            .ok_or_else(|| format!("RUNTIME_PROFILE_CONFLICT: unknown level {level}"))?;
        let id = entry
            .get("profileId")
            .and_then(Value::as_str)
            .ok_or("provenance.profileId is required")?;
        let entry_version = entry.get("version").and_then(Value::as_u64).unwrap_or(0);
        if !seen_profiles.insert((id, entry_version)) {
            return Err(format!(
                "RUNTIME_PROFILE_CONFLICT: inheritance cycle at {id}@{entry_version}"
            ));
        }
        if previous_level.is_some_and(|previous| rank <= previous) {
            return Err(format!(
                "RUNTIME_PROFILE_CONFLICT: inheritance is not monotonic at {level}"
            ));
        }
        previous_level = Some(rank);
    }
    Ok(())
}

fn validate_secrets(
    binding: &serde_json::Map<String, Value>,
    targets: &mut BTreeSet<String>,
) -> Result<(), String> {
    let empty = Vec::new();
    let secrets = binding
        .get("secrets")
        .and_then(Value::as_array)
        .unwrap_or(&empty);
    for secret in secrets {
        let target = secret
            .get("targetName")
            .and_then(Value::as_str)
            .ok_or("secret.targetName is required")?;
        let secret_version = secret.get("version").and_then(Value::as_u64).unwrap_or(0);
        if secret_version == 0 {
            return Err(format!(
                "RUNTIME_PROFILE_CONFLICT: secret {target} is still latest_at_admission"
            ));
        }
        if secret.get("redactionId").and_then(Value::as_str).is_none() {
            return Err(format!(
                "RUNTIME_PROFILE_CONFLICT: secret {target} has no redaction id"
            ));
        }
        if !targets.insert(target.to_string()) {
            return Err(format!(
                "RUNTIME_PROFILE_CONFLICT: target name {target} is bound twice"
            ));
        }
    }
    Ok(())
}

fn run_limits() -> Result<Value, String> {
    let limits = ServiceLimits {
        max_frame_bytes: FRAME_HEADER_BYTES + 8,
        max_payload_bytes: 8,
        ..ServiceLimits::default()
    };
    let codec = FrameCodec::new(limits);
    let frame = ServiceFrame::Negotiate(NegotiateMessage {
        client_range: VersionRange::v1(),
        capabilities: BTreeSet::new(),
        handshake: true,
    });
    match codec.encode(&frame) {
        Err(CodecError::FrameTooLarge) => Ok(Value::String("bounded".into())),
        _other => Err(format!(
            "expected bounded frame, got {other:?}",
            other = "<redacted>"
        )),
    }
}

fn run_suspend() -> Result<Value, String> {
    let codec = FrameCodec::default();
    let frame = ServiceFrame::Suspend(SuspendMessage {
        future: DurableFuture::Completion { id: 1 },
    });
    let encoded = codec.encode(&frame).map_err(|error| error.to_string())?;
    codec.decode(&encoded).map_err(|error| error.to_string())?;
    Ok(Value::String("suspended".into()))
}

fn run_future() -> Result<Value, String> {
    let future = DurableFuture::Quorum {
        required: 1,
        children: vec![DurableFuture::Signal {
            name: "wake".into(),
        }],
    };
    future
        .validate(0, &ServiceLimits::default())
        .map_err(|error| error.to_string())?;
    if matches!(
        future.validate(65, &ServiceLimits::default()),
        Err(LimitError::FutureDepth { .. })
    ) {
        Ok(Value::String("validated".into()))
    } else {
        Err("future depth limit was not enforced".into())
    }
}

fn run_backpressure() -> Result<Value, String> {
    let codec = FrameCodec::default();
    let frame = ServiceFrame::End(EndMessage {
        output: ValueOrFailure::Void,
    });
    let encoded = codec.encode(&frame).map_err(|error| error.to_string())?;
    let split = encoded.len() / 2;
    let mut decoder = FrameDecoder::new(codec);
    if !decoder
        .push(&encoded[..split])
        .map_err(|error| error.to_string())?
        .is_empty()
        || decoder.buffered_bytes() == 0
    {
        return Err("incremental decoder did not apply backpressure".into());
    }
    decoder
        .push(&encoded[split..])
        .map_err(|error| error.to_string())?;
    Ok(Value::String("incremental".into()))
}

#[cfg(test)]
mod tests {
    use crate::adapters::service::conformance::{
        ConformanceCase, ConformanceStatus, CorpusManifest, Expected, FixtureManifest, Value,
        run_case, run_manifest,
    };
    use serde_json::json;

    fn case(action: &str, given: Value, expect: Expected) -> ConformanceCase {
        ConformanceCase {
            id: action.into(),
            area: "test".into(),
            given,
            when: json!({"action": action}),
            expect,
        }
    }

    #[test]
    fn artifact_conformance_accepts_safe_references_and_rejects_payload_fields() {
        // Arrange
        let valid = case(
            "artifact",
            json!({
                "artifact": {
                    "schemaVersion": 1,
                    "artifactId": "art_orders",
                    "scope": {"tenant": "tenant", "namespace": "namespace"},
                    "byteSize": 1,
                    "format": "parquet",
                    "contentType": "application/vnd.apache.parquet"
                }
            }),
            Expected::Pass {
                value: Some(json!("validated")),
            },
        );
        let forbidden = case(
            "artifact",
            json!({"artifact": {"path": "/tmp/orders"}}),
            Expected::Fail {
                code: "forbidden field path".into(),
            },
        );

        // Act
        let valid_result = run_case(&valid);
        let forbidden_result = run_case(&forbidden);

        // Assert
        assert_eq!(valid_result.status, ConformanceStatus::Pass);
        assert_eq!(forbidden_result.status, ConformanceStatus::Pass);
    }

    #[test]
    fn conformance_case_reports_unsupported_actions_and_skipped_expectations() {
        // Arrange
        let unsupported = case(
            "unsupported",
            json!({}),
            Expected::Fail {
                code: "unsupported action unsupported".into(),
            },
        );
        let skipped = case(
            "missing",
            json!({}),
            Expected::Skipped {
                reason: "not implemented on this host".into(),
            },
        );

        // Act
        let unsupported_result = run_case(&unsupported);
        let skipped_result = run_case(&skipped);

        // Assert
        assert_eq!(unsupported_result.status, ConformanceStatus::Pass);
        assert_eq!(
            skipped_result.status,
            ConformanceStatus::Skipped {
                reason: "not implemented on this host".into()
            }
        );
    }

    #[test]
    fn manifest_execution_preserves_case_order_and_result_ids() {
        // Arrange
        let manifest = CorpusManifest {
            corpus: "core".into(),
            schema_version: 1,
            fixture: FixtureManifest {
                path: "fixture.json".into(),
                sha256: "sha256:test".into(),
            },
            cases: vec![
                case(
                    "first",
                    json!({}),
                    Expected::Skipped {
                        reason: "first reason".into(),
                    },
                ),
                case(
                    "second",
                    json!({}),
                    Expected::Skipped {
                        reason: "second reason".into(),
                    },
                ),
            ],
        };

        // Act
        let results = run_manifest(&manifest);

        // Assert
        assert_eq!(
            results
                .iter()
                .map(|result| result.id.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "second"]
        );
        assert!(
            results
                .iter()
                .all(|result| matches!(result.status, ConformanceStatus::Skipped { .. }))
        );
    }

    #[test]
    fn supported_conformance_actions_execute_their_observable_contracts() {
        // Arrange
        let artifact = json!({
            "schemaVersion": 1,
            "artifactId": "art_orders",
            "scope": {"tenant": "tenant", "namespace": "namespace"},
            "byteSize": 10,
            "format": "parquet",
            "contentType": "application/vnd.apache.parquet"
        });
        let mut replay = case(
            "replay",
            json!({"expected": "digest"}),
            Expected::Pass { value: None },
        );
        replay.when["received"] = json!("digest");
        let mut fault = case("fault", json!({}), Expected::Pass { value: None });
        fault.when["point"] = json!("after_wake");
        let mut profile = case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "secrets": [{"targetName": "api", "version": 1, "redactionId": "redact"}]
                }
            }),
            Expected::Pass { value: None },
        );
        profile.when["tenant"] = json!("tenant");
        let cases = vec![
            case(
                "negotiate",
                json!({"client": {"min": 1, "max": 1}, "server": {"min": 1, "max": 1}}),
                Expected::Pass { value: None },
            ),
            case("codec", json!({}), Expected::Pass { value: None }),
            replay,
            case("commands", json!({}), Expected::Pass { value: None }),
            fault,
            case("limits", json!({}), Expected::Pass { value: None }),
            case("suspend", json!({}), Expected::Pass { value: None }),
            case("future", json!({}), Expected::Pass { value: None }),
            case("backpressure", json!({}), Expected::Pass { value: None }),
            case(
                "wire",
                json!({"position": {"offset": [0, 1, 255]}}),
                Expected::Pass { value: None },
            ),
            case(
                "artifact",
                json!({"artifact": artifact}),
                Expected::Pass { value: None },
            ),
            case(
                "etl",
                json!({"load": {"batchKey": "batch", "fencingToken": 1}}),
                Expected::Pass { value: None },
            ),
            case(
                "cdc",
                json!({"consumer": {"currentEpoch": 1, "receivedEpoch": 1}}),
                Expected::Pass { value: None },
            ),
            profile,
        ];

        // Act
        let results = run_manifest(&CorpusManifest {
            corpus: "supported".into(),
            schema_version: 1,
            fixture: FixtureManifest {
                path: "fixture".into(),
                sha256: "sha256:test".into(),
            },
            cases,
        });

        // Assert
        assert_eq!(results.len(), 14);
        assert!(
            results
                .iter()
                .all(|result| result.status == ConformanceStatus::Pass)
        );
    }

    #[test]
    fn conformance_validators_cover_malformed_artifact_etl_cdc_wire_and_replay_inputs() {
        // Arrange
        let mut cases = vec![
            case(
                "artifact",
                json!({}),
                Expected::Fail {
                    code: "missing artifact".into(),
                },
            ),
            case(
                "artifact",
                json!({"artifact": {"schemaVersion": 2}}),
                Expected::Fail {
                    code: "unsupported artifact schema".into(),
                },
            ),
            case(
                "artifact",
                json!({"artifact": {"schemaVersion": 1}}),
                Expected::Fail {
                    code: "missing artifactId".into(),
                },
            ),
            case(
                "artifact",
                json!({"artifact": {"schemaVersion": 1, "artifactId": "orders"}}),
                Expected::Fail {
                    code: "artifact id must be opaque".into(),
                },
            ),
            case(
                "artifact",
                json!({
                    "artifact": {
                        "schemaVersion": 1,
                        "artifactId": "art_orders",
                        "scope": {}
                    }
                }),
                Expected::Fail {
                    code: "artifact scope is required".into(),
                },
            ),
            case(
                "artifact",
                json!({
                    "artifact": {
                        "schemaVersion": 1,
                        "artifactId": "art_orders",
                        "scope": {"tenant": "tenant", "namespace": "namespace"}
                    }
                }),
                Expected::Fail {
                    code: "artifact byte size must be positive".into(),
                },
            ),
            case(
                "artifact",
                json!({
                    "artifact": {
                        "schemaVersion": 1,
                        "artifactId": "art_orders",
                        "scope": {"tenant": "tenant", "namespace": "namespace"},
                        "byteSize": 1
                    }
                }),
                Expected::Fail {
                    code: "missing format".into(),
                },
            ),
            case(
                "artifact",
                json!({
                    "artifact": {
                        "schemaVersion": 1,
                        "artifactId": "art_orders",
                        "scope": {"tenant": "tenant", "namespace": "namespace"},
                        "byteSize": 1,
                        "format": "csv"
                    }
                }),
                Expected::Fail {
                    code: "artifact format must be parquet or arrow_ipc".into(),
                },
            ),
            case(
                "artifact",
                json!({
                    "artifact": {
                        "schemaVersion": 1,
                        "artifactId": "art_orders",
                        "scope": {"tenant": "tenant", "namespace": "namespace"},
                        "byteSize": 1,
                        "format": "parquet",
                        "contentType": "wrong"
                    }
                }),
                Expected::Fail {
                    code: "parquet content type is required".into(),
                },
            ),
            case(
                "etl",
                json!({}),
                Expected::Fail {
                    code: "missing load".into(),
                },
            ),
            case(
                "etl",
                json!({"load": {}}),
                Expected::Fail {
                    code: "missing batch key".into(),
                },
            ),
            case(
                "etl",
                json!({"load": {"batchKey": "batch", "contentMismatch": true}}),
                Expected::Fail {
                    code: "BATCH_KEY_CONTENT_MISMATCH".into(),
                },
            ),
            case(
                "etl",
                json!({"load": {"batchKey": "batch", "status": "committed"}}),
                Expected::Pass {
                    value: Some(json!("already_committed")),
                },
            ),
            case(
                "etl",
                json!({"load": {"batchKey": "batch"}}),
                Expected::Fail {
                    code: "FENCING_TOKEN_STALE".into(),
                },
            ),
            case(
                "cdc",
                json!({}),
                Expected::Fail {
                    code: "missing consumer".into(),
                },
            ),
            case(
                "cdc",
                json!({"consumer": {}}),
                Expected::Fail {
                    code: "missing current epoch".into(),
                },
            ),
            case(
                "cdc",
                json!({"consumer": {"currentEpoch": 1}}),
                Expected::Fail {
                    code: "missing received epoch".into(),
                },
            ),
            case(
                "cdc",
                json!({"consumer": {"currentEpoch": 1, "receivedEpoch": 2}}),
                Expected::Fail {
                    code: "EPOCH_FENCED".into(),
                },
            ),
            case(
                "cdc",
                json!({
                    "consumer": {
                        "currentEpoch": 1,
                        "receivedEpoch": 1,
                        "checkpointBehindRetention": true
                    }
                }),
                Expected::Fail {
                    code: "CHECKPOINT_BEHIND_RETENTION".into(),
                },
            ),
            case(
                "wire",
                json!({"position": {"epoch": 1, "offset": [0]}}),
                Expected::Fail {
                    code: "epoch must be carried".into(),
                },
            ),
            case(
                "wire",
                json!({"position": {}}),
                Expected::Fail {
                    code: "missing offset".into(),
                },
            ),
            case(
                "wire",
                json!({"position": {"offset": "not-an-array"}}),
                Expected::Fail {
                    code: "offset must be an array".into(),
                },
            ),
            case(
                "wire",
                json!({"position": {"offset": [256]}}),
                Expected::Fail {
                    code: "outside byte range".into(),
                },
            ),
            case(
                "replay",
                json!({}),
                Expected::Fail {
                    code: "missing expected".into(),
                },
            ),
        ];
        let mut missing_received = case(
            "replay",
            json!({"expected": "digest"}),
            Expected::Fail {
                code: "missing received".into(),
            },
        );
        missing_received.when["received"] = json!(null);
        cases.push(missing_received);

        // Act
        let results = cases.iter().map(run_case).collect::<Vec<_>>();

        // Assert
        assert_eq!(results.len(), 25);
        assert!(
            results
                .iter()
                .all(|result| result.status == ConformanceStatus::Pass),
            "unexpected conformance result: {results:?}"
        );
    }

    #[test]
    fn conformance_profiles_and_negotiate_validate_all_nested_constraints() {
        // Arrange
        let mut cases = Vec::new();
        cases.push(case(
            "negotiate",
            json!({}),
            Expected::Fail {
                code: "missing range".into(),
            },
        ));
        cases.push(case(
            "negotiate",
            json!({"client": {}}),
            Expected::Fail {
                code: "missing min".into(),
            },
        ));
        cases.push(case(
            "negotiate",
            json!({"client": {"min": 99}}),
            Expected::Fail {
                code: "unknown min".into(),
            },
        ));
        let codec_default = case("codec", json!({}), Expected::Pass { value: None });
        let mut codec_custom = case(
            "codec",
            json!({}),
            Expected::Pass {
                value: Some(json!("custom")),
            },
        );
        codec_custom.when["result"] = json!("custom");
        cases.push(codec_default.clone());
        cases.push(codec_custom);

        let profile_missing = case(
            "profile",
            json!({}),
            Expected::Fail {
                code: "missing binding".into(),
            },
        );
        cases.push(profile_missing);
        cases.push(case(
            "profile",
            json!({"binding": []}),
            Expected::Fail {
                code: "binding must be an object".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({"binding": {}}),
            Expected::Fail {
                code: "binding.version is required".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({"binding": {"version": 0}}),
            Expected::Fail {
                code: "PROFILE_VERSION_UNAVAILABLE".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({"binding": {"version": 1}}),
            Expected::Fail {
                code: "RUNTIME_PROFILE_SCOPE_DENIED".into(),
            },
        ));
        let mut tenant_mismatch = case(
            "profile",
            json!({"binding": {"version": 1, "tenant": "tenant-a"}}),
            Expected::Fail {
                code: "tenant mismatch".into(),
            },
        );
        tenant_mismatch.when["tenant"] = json!("tenant-b");
        cases.push(tenant_mismatch);
        cases.push(case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "provenance": [{}]
                }
            }),
            Expected::Fail {
                code: "provenance.level is required".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "provenance": [{"level": "unknown", "profileId": "id"}]
                }
            }),
            Expected::Fail {
                code: "unknown level".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "provenance": [{"level": "global"}]
                }
            }),
            Expected::Fail {
                code: "provenance.profileId is required".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "provenance": [
                        {"level": "global", "profileId": "id", "version": 1},
                        {"level": "global", "profileId": "id", "version": 1}
                    ]
                }
            }),
            Expected::Fail {
                code: "inheritance cycle".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "provenance": [
                        {"level": "tenant", "profileId": "tenant", "version": 1},
                        {"level": "global", "profileId": "global", "version": 1}
                    ]
                }
            }),
            Expected::Fail {
                code: "not monotonic".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "secrets": [{}]
                }
            }),
            Expected::Fail {
                code: "secret.targetName is required".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "secrets": [{"targetName": "api"}]
                }
            }),
            Expected::Fail {
                code: "still latest_at_admission".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "secrets": [{"targetName": "api", "version": 1}]
                }
            }),
            Expected::Fail {
                code: "has no redaction id".into(),
            },
        ));
        cases.push(case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "secrets": [
                        {"targetName": "api", "version": 1, "redactionId": "one"},
                        {"targetName": "api", "version": 2, "redactionId": "two"}
                    ]
                }
            }),
            Expected::Fail {
                code: "bound twice".into(),
            },
        ));
        let mut missing_target = case(
            "profile",
            json!({
                "binding": {
                    "version": 1,
                    "tenant": "tenant",
                    "secrets": [{"targetName": "api", "version": 1, "redactionId": "one"}]
                }
            }),
            Expected::Fail {
                code: "SECRET_REFERENCE_NOT_FOUND".into(),
            },
        );
        missing_target.when["requestedTarget"] = json!("missing");
        cases.push(missing_target);

        // Act
        let results = cases.iter().map(run_case).collect::<Vec<_>>();

        // Assert
        assert_eq!(results.len(), 21);
        assert!(
            results
                .iter()
                .all(|result| result.status == ConformanceStatus::Pass)
        );
        assert_eq!(codec_default.when["result"], Value::Null);
    }

    #[test]
    fn conformance_status_reports_expected_value_and_error_mismatches() {
        // Arrange
        let mut wrong_value = case(
            "replay",
            json!({"expected": "same"}),
            Expected::Pass {
                value: Some(json!("different")),
            },
        );
        wrong_value.when["received"] = json!("same");
        let mut wrong_error = case(
            "replay",
            json!({"expected": "same"}),
            Expected::Fail {
                code: "OtherError".into(),
            },
        );
        wrong_error.when["received"] = json!("different");
        let expected_error_but_success = case(
            "replay",
            json!({"expected": "same"}),
            Expected::Fail {
                code: "JournalMismatch".into(),
            },
        );
        let missing_action = ConformanceCase {
            id: "missing-action".into(),
            area: "test".into(),
            given: json!({}),
            when: json!({}),
            expect: Expected::Fail {
                code: "missing action".into(),
            },
        };

        // Act
        let results = [
            run_case(&wrong_value),
            run_case(&wrong_error),
            run_case(&expected_error_but_success),
            run_case(&missing_action),
        ];

        // Assert
        assert!(
            results[..3]
                .iter()
                .all(|result| { matches!(result.status, ConformanceStatus::Fail { .. }) })
        );
        assert_eq!(results[3].status, ConformanceStatus::Pass);
    }
}
