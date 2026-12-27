//! R1/R2 replay tests over the frozen transcripts.

use crate::baseline::BaselineDir;
use crate::hosts::CurrentHost;
use crate::replay::CompatReplay;
use crate::transcript::{NormalizedPath, TranscriptSet};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use flektor_host::protocol_impl::flektor_control_v1 as control;
use prost::Message;
use serde_json::Value;

impl CompatReplay {
    fn frozen() -> Self {
        let mut transcripts = TranscriptSet::load(&BaselineDir::frozen()).unwrap();
        // The frozen pre-release transcript carried an ignored field outside the protobuf
        // NegotiateRequest. The current Connect JSON gateway rejects unknown fields, so replay
        // the protobuf-defined request while a separate test verifies rejection of the old form.
        if let Some(request) = transcripts.negotiate.request.as_object_mut() {
            request.remove("scope");
        }
        if let Some(request) = transcripts.register.request.as_object_mut()
            && let Some(document) = request.remove("document")
        {
            let bytes = serde_json::to_vec(&document).expect("serialize frozen workflow");
            request.insert("documentJson".into(), Value::String(STANDARD.encode(bytes)));
        }
        if let Some(request) = transcripts.start.request.as_object_mut() {
            if let Some(workflow_id) = request.remove("workflowId") {
                request.insert("registeredWorkflowId".into(), workflow_id);
            }
            request.insert(
                "registeredWorkflowVersion".into(),
                Value::String("1.0.0".into()),
            );
            if let Some(input) = request.remove("input") {
                let bytes = serde_json::to_vec(&input).expect("serialize frozen input");
                request.insert("inputJson".into(), Value::String(STANDARD.encode(bytes)));
            }
        }
        Self::new(transcripts)
    }
}

#[tokio::test]
async fn baseline_transcripts_replay_against_current_host() {
    // Arrange
    let replay = CompatReplay::frozen();
    let host = CurrentHost::start().await;

    // Act
    let outcome = replay.replay_against_host(&host).await;
    host.stop().await;

    // Assert
    assert!(
        outcome.is_ok(),
        "current Host diverges from the baseline: {outcome:?}"
    );
}

#[tokio::test]
async fn frozen_pre_release_list_executions_request_rejects_retired_scope_fields() {
    // Arrange
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../contracts/1.0.0/fixtures/control-service-n-1-list-executions.json"
    ))
    .expect("decode frozen N-1 ListExecutions fixture");
    let request = fixture["expected"].clone();
    let host = CurrentHost::start().await;

    // Act
    let response = host
        .post(
            "/flektor.control.v1.ControlService/ListExecutions",
            &request,
        )
        .await;
    host.stop().await;

    // Assert
    assert_eq!(
        response.status, 400,
        "retired scope should be rejected: {response:?}"
    );
    assert_eq!(
        response.body["message"],
        "request contains an unknown or non-canonical field"
    );
}

#[tokio::test]
async fn host_rejects_a_field_outside_the_negotiate_protobuf_request() {
    // Arrange
    let transcript = TranscriptSet::load(&BaselineDir::frozen()).unwrap();
    let host = CurrentHost::start().await;
    let mut request = transcript.negotiate.request.clone();
    request["unexpectedField"] = Value::Bool(true);

    // Act
    let response = host.post(&transcript.negotiate.method, &request).await;
    host.stop().await;

    // Assert
    assert_eq!(response.status, 400);
    assert_eq!(
        response.body["message"],
        "request contains an unknown or non-canonical field"
    );
}

#[test]
fn frozen_pre_release_list_executions_scope_wire_is_retired() {
    // Arrange
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../contracts/1.0.0/fixtures/control-service-n-1-list-executions.json"
    ))
    .expect("decode frozen N-1 ListExecutions fixture");
    let wire = hex::decode(
        fixture["requestWireHex"]
            .as_str()
            .expect("fixture protobuf bytes"),
    )
    .expect("decode fixture hexadecimal bytes");

    // Act
    let request = control::ListExecutionsRequest::decode(wire.as_slice())
        .expect("current protocol decodes the N-1 ListExecutions request");

    // Assert: the old namespace/environment tags cannot form an explicit current product scope.
    assert_eq!(fixture["sourceCommit"], "b6b27ec0");
    assert_eq!(
        fixture["method"],
        "flektor.control.v1.ControlService.ListExecutions"
    );
    let expected_scope = &fixture["expected"]["scope"];
    let scope = request.scope.expect("N-1 scope");
    assert_eq!(
        scope.organization,
        expected_scope["namespace"].as_str().expect("N-1 namespace")
    );
    assert_eq!(
        scope.project,
        expected_scope["environment"]
            .as_str()
            .expect("N-1 environment")
    );
    assert!(scope.environment.is_empty());
    assert_eq!(
        request.page_size,
        fixture["expected"]["pageSize"]
            .as_u64()
            .expect("N-1 page size") as u32
    );
}

#[tokio::test]
async fn baseline_current_client_accepts_baseline_responses() {
    // Arrange
    let replay = CompatReplay::frozen();

    // Act
    let outcome = replay.replay_against_client().await;

    // Assert
    let result = outcome.unwrap_or_else(|failure| panic!("current client diverges: {failure}"));
    assert_eq!(result.output, Some(serde_json::json!({"compat": true})));
}

#[tokio::test]
async fn replay_reports_a_semantic_difference_in_a_frozen_response() {
    // Arrange
    let mut transcripts = TranscriptSet::load(&BaselineDir::frozen()).unwrap();
    transcripts.register.response.body["digest"] = serde_json::json!("sha256:tampered");
    let replay = CompatReplay::new(transcripts);
    let host = CurrentHost::start().await;

    // Act
    let outcome = replay.replay_against_host(&host).await;
    host.stop().await;

    // Assert
    assert!(outcome.is_err(), "a changed response must fail the replay");
}

#[tokio::test]
async fn normalization_never_masks_scope_version_status_or_errors() {
    // Arrange
    let protected = [
        "/request/scope/namespace",
        "/request/workflowVersion",
        "/response/body/status",
        "/response/body/errorEnvelope",
        "/response/body/errorCode",
    ];

    // Act
    let accepted: Vec<_> = protected
        .iter()
        .filter(|path| NormalizedPath::try_from((**path).to_owned()).is_ok())
        .collect();

    // Assert
    assert!(
        accepted.is_empty(),
        "protected paths were accepted: {accepted:?}"
    );
}
