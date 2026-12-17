//! Regeneration of the frozen baseline.
//!
//! The baseline is written once from the code at the baseline commit and then treated as
//! immutable. Regenerating it is a re-baseline and requires a migration guide; run it with
//! `cargo test -p flektor-sdk --features protocol,postgres,code,bindings --test compat_matrix --
//! --ignored rebaseline --exact`.

use std::env;
use std::path::Path;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use flektor_host::protocol_impl::{CLIENT_CAPABILITIES, CONTRACT_DIGEST, CONTRACT_VERSION};
use serde_json::{Value, json};

use crate::baseline::{BaselineDir, BaselineManifest};
use crate::bindings::BindingFreezer;
use crate::hosts::CurrentHost;
use crate::transcript::{NormalizedPath, Transcript, TranscriptResponse, TranscriptSet};

/// Records the baseline from the current sources.
pub struct BaselineRecorder<'a> {
    dir: &'a BaselineDir,
}

impl<'a> BaselineRecorder<'a> {
    const SCOPE: (&'static str, &'static str, &'static str) = ("local", "default", "default");
    const WORKFLOW_ID: &'static str = "compat-baseline";
    const EXECUTION_ID: &'static str = "compat-execution";
    const RUN_ID: &'static str = "run-0";

    #[must_use]
    pub fn new(dir: &'a BaselineDir) -> Self {
        Self { dir }
    }

    pub async fn record(&self, reason: &str, migration_guide: Option<String>) {
        let transcripts = self.transcripts().await;
        for transcript in [
            &transcripts.negotiate,
            &transcripts.register,
            &transcripts.start,
            &transcripts.result,
        ] {
            assert_eq!(
                transcript.response.status, 200,
                "{} must succeed before it is frozen: {}",
                transcript.method, transcript.response.body
            );
        }
        transcripts.store(self.dir).expect("transcripts");
        BindingFreezer::new(self.dir)
            .freeze()
            .expect("binding fixtures");
        let manifest =
            BaselineManifest::compute(self.dir, reason, migration_guide).expect("manifest");
        self.dir.write_manifest(&manifest).expect("write manifest");
    }

    async fn transcripts(&self) -> TranscriptSet {
        let host = CurrentHost::start().await;
        let scope = json!({
            "organization": Self::SCOPE.0,
            "project": Self::SCOPE.1,
            "environment": Self::SCOPE.2
        });
        let document = json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": Self::WORKFLOW_ID, "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {"compat": true}}]
        });
        let negotiate = Self::exchange(
            &host,
            "/flektor.engine.v1.EngineService/Negotiate",
            json!({
                "clientMinVersion": 1,
                "clientMaxVersion": 1,
                "capabilities": CLIENT_CAPABILITIES,
                "handshake": true,
                "contractDigest": CONTRACT_DIGEST,
                "productVersion": CONTRACT_VERSION,
                "errorContractVersion": "1.0.0",
            }),
            &["/request/contractDigest", "/response/body/contractDigest"],
        )
        .await;
        let register = Self::exchange(
            &host,
            "/flektor.control.v1.ControlService/RegisterGraphWorkflow",
            json!({
                "scope": scope,
                "requestId": "compat-register",
                "idempotencyKey": "flektor-rust-sdk-register-compat-baseline-1.0.0",
                "workflowId": Self::WORKFLOW_ID,
                "workflowVersion": "1.0.0",
                "documentJson": STANDARD.encode(
                    serde_json::to_vec(&document).expect("serialize current workflow document")
                ),
            }),
            &["/request/requestId"],
        )
        .await;
        let input = json!({});
        let start_request = json!({
            "scope": scope,
            "requestId": "compat-start",
            "registeredWorkflowId": Self::WORKFLOW_ID,
            "registeredWorkflowVersion": "1.0.0",
            "inputJson": STANDARD.encode(
                serde_json::to_vec(&input).expect("serialize current workflow input")
            ),
            "executionId": Self::EXECUTION_ID,
            "runId": Self::RUN_ID,
            "collectResult": true,
        });
        let result_request = json!({
            "scope": scope,
            "execution": {"executionId": Self::EXECUTION_ID, "runId": Self::RUN_ID},
        });
        let start_method = "/flektor.control.v1.ControlService/StartExecution";
        let result_method = "/flektor.control.v1.ControlService/TakeExecutionResult";
        let (started, taken) = tokio::join!(
            host.post(start_method, &start_request),
            host.post(result_method, &result_request)
        );
        host.stop().await;
        TranscriptSet {
            negotiate,
            register,
            start: Self::transcript(
                start_method,
                start_request,
                started,
                &["/request/requestId", "/response/body/submittedAt"],
            ),
            result: Self::transcript(
                result_method,
                result_request,
                taken,
                &["/response/body/traceJson"],
            ),
        }
    }

    async fn exchange(
        host: &CurrentHost,
        method: &str,
        request: Value,
        normalize: &[&str],
    ) -> Transcript {
        let response = host.post(method, &request).await;
        Self::transcript(method, request, response, normalize)
    }

    fn transcript(
        method: &str,
        request: Value,
        response: TranscriptResponse,
        normalize: &[&str],
    ) -> Transcript {
        Transcript {
            method: method.to_owned(),
            request,
            response,
            normalize: normalize
                .iter()
                .map(|path| NormalizedPath::try_from((*path).to_owned()).expect("allowed path"))
                .collect(),
        }
    }
}

#[tokio::test]
#[ignore = "re-baselines the frozen compatibility fixtures"]
async fn rebaseline() {
    // Arrange
    let dir = BaselineDir::frozen();
    let reason = env::var("FLEKTOR_REBASELINE_REASON")
        .unwrap_or_else(|_| "Initial baseline captured from the 1.0.0 development tree".into());
    let guide = env::var("FLEKTOR_REBASELINE_GUIDE").ok();
    assert!(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../contracts")
            .is_dir()
    );

    // Act
    BaselineRecorder::new(&dir).record(&reason, guide).await;

    // Assert
    let manifest = dir.read_manifest().expect("manifest");
    assert!(manifest.verify(&dir).expect("verify").is_empty());
}
